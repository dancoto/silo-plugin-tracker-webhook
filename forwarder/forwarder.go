package forwarder

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	configKeyWebhook = "webhook"

	defaultTimeoutSeconds = 5
	minTimeoutSeconds     = 1
	maxTimeoutSeconds     = 9

	headerEventID       = "X-Silo-Event-Id"
	headerEventName     = "X-Silo-Event-Name"
	headerWebhookSecret = "X-Webhook-Secret"

	testEventName = "plugin.test"

	maxErrorBodyBytes = 512
)

// Config holds the parsed webhook target configuration.
type Config struct {
	URL     string
	Secret  string
	Timeout time.Duration
}

// Options configures a Server instance.
type Options struct {
	Version    string
	HTTPClient *http.Client
	Now        func() time.Time
}

// Envelope is the JSON body POSTed to the configured webhook receiver.
type Envelope struct {
	EventID   string         `json:"event_id,omitempty"`
	EventName string         `json:"event_name"`
	SentAt    time.Time      `json:"sent_at"`
	Payload   map[string]any `json:"payload"`
}

// Server implements Silo's EventConsumer and ConfigurationChecks gRPC services.
type Server struct {
	pluginv1.UnimplementedEventConsumerServer
	pluginv1.UnimplementedConfigurationChecksServer

	version    string
	httpClient *http.Client
	now        func() time.Time

	mu  sync.RWMutex
	cfg Config
}

// NewServer constructs a webhook forwarding server.
func NewServer(opts Options) *Server {
	client := opts.HTTPClient
	if client == nil {
		client = &http.Client{}
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &Server{
		version:    strings.TrimSpace(opts.Version),
		httpClient: client,
		now:        nowFn,
		cfg: Config{
			Timeout: time.Duration(defaultTimeoutSeconds) * time.Second,
		},
	}
}

// Configure stores the plugin's saved global configuration.
// Per the SDK contract, Configure must succeed even when entries are empty or
// incomplete so the plugin can start and answer ConfigurationChecks.
func (s *Server) Configure(_ context.Context, entries []*pluginv1.ConfigEntry) error {
	cfg := parseConfig(entries)
	s.mu.Lock()
	s.cfg = cfg
	s.mu.Unlock()
	return nil
}

// CurrentConfig returns a snapshot of the active configuration.
func (s *Server) CurrentConfig() Config {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.cfg
}

// HandleEvent forwards a Silo catalog event to the configured webhook URL.
func (s *Server) HandleEvent(ctx context.Context, req *pluginv1.HandleEventRequest) (*pluginv1.HandleEventResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "event request is required")
	}
	eventName := strings.TrimSpace(req.GetEventName())
	if eventName == "" {
		return nil, status.Error(codes.InvalidArgument, "event_name is required")
	}

	cfg := s.CurrentConfig()
	if err := validateConfig(cfg); err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "webhook is not configured: %v", err)
	}

	payload := map[string]any{}
	if req.GetPayload() != nil {
		payload = req.GetPayload().AsMap()
	}

	env := Envelope{
		EventID:   strings.TrimSpace(req.GetEventId()),
		EventName: eventName,
		SentAt:    s.now().UTC(),
		Payload:   payload,
	}

	if err := s.deliver(ctx, cfg, env); err != nil {
		return nil, status.Errorf(codes.Unavailable, "deliver %s: %v", eventName, redactSecret(err.Error(), cfg.Secret))
	}
	return &pluginv1.HandleEventResponse{}, nil
}

// TestConfiguration verifies staged webhook settings by sending a synthetic
// plugin.test event to the configured URL.
func (s *Server) TestConfiguration(ctx context.Context, req *pluginv1.TestConfigurationRequest) (*pluginv1.TestConfigurationResponse, error) {
	cfg := parseConfig(req.GetConfig())
	if err := validateConfig(cfg); err != nil {
		return &pluginv1.TestConfigurationResponse{
			Ok:      false,
			Message: err.Error(),
		}, nil
	}

	env := Envelope{
		EventID:   fmt.Sprintf("test-%d", s.now().UnixNano()),
		EventName: testEventName,
		SentAt:    s.now().UTC(),
		Payload: map[string]any{
			"test": true,
		},
	}

	if err := s.deliver(ctx, cfg, env); err != nil {
		return &pluginv1.TestConfigurationResponse{
			Ok:      false,
			Message: fmt.Sprintf("Could not deliver test webhook to %s: %s", cfg.URL, redactSecret(err.Error(), cfg.Secret)),
		}, nil
	}
	return &pluginv1.TestConfigurationResponse{Ok: true}, nil
}

func (s *Server) deliver(ctx context.Context, cfg Config, env Envelope) error {
	body, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("encode envelope: %w", err)
	}

	callCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()

	httpReq, err := http.NewRequestWithContext(callCtx, http.MethodPost, cfg.URL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("User-Agent", s.userAgent())
	httpReq.Header.Set(headerEventName, env.EventName)
	if env.EventID != "" {
		httpReq.Header.Set(headerEventID, env.EventID)
	}
	if cfg.Secret != "" {
		httpReq.Header.Set(headerWebhookSecret, cfg.Secret)
	}

	resp, err := s.httpClient.Do(httpReq)
	if err != nil {
		return fmt.Errorf("http post: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil
	}

	errBody, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	snippet := strings.TrimSpace(string(errBody))
	if snippet != "" {
		return fmt.Errorf("receiver returned HTTP %d: %s", resp.StatusCode, snippet)
	}
	return fmt.Errorf("receiver returned HTTP %d", resp.StatusCode)
}

func (s *Server) userAgent() string {
	if s.version == "" {
		return "silo-plugin-tracker-webhook/dev"
	}
	return "silo-plugin-tracker-webhook/" + s.version
}

func parseConfig(entries []*pluginv1.ConfigEntry) Config {
	cfg := Config{
		Timeout: time.Duration(defaultTimeoutSeconds) * time.Second,
	}
	for _, entry := range entries {
		if entry == nil || entry.GetKey() != configKeyWebhook || entry.GetValue() == nil {
			continue
		}
		fields := entry.GetValue().AsMap()
		if rawURL, ok := fields["url"].(string); ok {
			cfg.URL = strings.TrimSpace(rawURL)
		}
		if rawSecret, ok := fields["secret"].(string); ok {
			cfg.Secret = strings.TrimSpace(rawSecret)
		}
		if rawTimeout, ok := fields["timeout_seconds"].(float64); ok {
			secs := int(rawTimeout)
			if secs < minTimeoutSeconds {
				secs = minTimeoutSeconds
			} else if secs > maxTimeoutSeconds {
				secs = maxTimeoutSeconds
			}
			cfg.Timeout = time.Duration(secs) * time.Second
		}
	}
	return cfg
}

func validateConfig(cfg Config) error {
	if cfg.URL == "" {
		return errors.New("webhook URL is required")
	}
	parsed, err := url.Parse(cfg.URL)
	if err != nil || !parsed.IsAbs() || parsed.Host == "" {
		return errors.New("webhook URL must be an absolute http:// or https:// URL")
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return fmt.Errorf("webhook URL scheme %q is not supported; use http or https", parsed.Scheme)
	}
	return nil
}

func redactSecret(msg, secret string) string {
	if secret == "" {
		return msg
	}
	return strings.ReplaceAll(msg, secret, "[REDACTED]")
}
