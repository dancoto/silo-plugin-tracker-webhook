package forwarder

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

func configEntry(t *testing.T, fields map[string]any) []*pluginv1.ConfigEntry {
	t.Helper()
	val, err := structpb.NewStruct(fields)
	if err != nil {
		t.Fatalf("new struct: %v", err)
	}
	return []*pluginv1.ConfigEntry{
		{
			Key:   "webhook",
			Value: val,
		},
	}
}

func TestHandleEventForwardsEnvelopeAndHeaders(t *testing.T) {
	t.Parallel()

	fixedNow := time.Date(2026, 12, 20, 18, 0, 0, 0, time.UTC)
	var gotHeaders http.Header
	var gotEnv Envelope

	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("method = %s, want POST", r.Method)
		}
		gotHeaders = r.Header.Clone()
		if err := json.NewDecoder(r.Body).Decode(&gotEnv); err != nil {
			t.Errorf("decode body: %v", err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()

	srv := NewServer(Options{
		Version:    "0.1.0",
		HTTPClient: receiver.Client(),
		Now:        func() time.Time { return fixedNow },
	})
	if err := srv.Configure(context.Background(), configEntry(t, map[string]any{
		"url":             receiver.URL,
		"secret":          "super-secret-value",
		"timeout_seconds": 4,
	})); err != nil {
		t.Fatalf("configure: %v", err)
	}

	payload, err := structpb.NewStruct(map[string]any{
		"session_id": "sess-1",
		"state":      "stopped",
		"history": map[string]any{
			"media_item_id": "episode:123",
			"completed":     true,
		},
	})
	if err != nil {
		t.Fatalf("new payload: %v", err)
	}

	_, err = srv.HandleEvent(context.Background(), &pluginv1.HandleEventRequest{
		EventId:   "evt-42",
		EventName: "session.stopped",
		Payload:   payload,
	})
	if err != nil {
		t.Fatalf("HandleEvent: %v", err)
	}

	if gotHeaders.Get("Content-Type") != "application/json" {
		t.Errorf("Content-Type = %q", gotHeaders.Get("Content-Type"))
	}
	if gotHeaders.Get("User-Agent") != "silo-plugin-tracker-webhook/0.1.0" {
		t.Errorf("User-Agent = %q", gotHeaders.Get("User-Agent"))
	}
	if gotHeaders.Get("X-Silo-Event-Id") != "evt-42" {
		t.Errorf("X-Silo-Event-Id = %q", gotHeaders.Get("X-Silo-Event-Id"))
	}
	if gotHeaders.Get("X-Silo-Event-Name") != "session.stopped" {
		t.Errorf("X-Silo-Event-Name = %q", gotHeaders.Get("X-Silo-Event-Name"))
	}
	if gotHeaders.Get("X-Webhook-Secret") != "super-secret-value" {
		t.Errorf("X-Webhook-Secret = %q", gotHeaders.Get("X-Webhook-Secret"))
	}

	if gotEnv.EventID != "evt-42" || gotEnv.EventName != "session.stopped" || !gotEnv.SentAt.Equal(fixedNow) {
		t.Fatalf("unexpected envelope: %+v", gotEnv)
	}
	if gotEnv.Payload["session_id"] != "sess-1" {
		t.Errorf("payload.session_id = %v", gotEnv.Payload["session_id"])
	}
}

func TestHandleEventReturnsErrorWhenUnconfigured(t *testing.T) {
	t.Parallel()

	srv := NewServer(Options{})
	if err := srv.Configure(context.Background(), nil); err != nil {
		t.Fatalf("Configure(nil) should succeed, got %v", err)
	}

	_, err := srv.HandleEvent(context.Background(), &pluginv1.HandleEventRequest{
		EventId:   "evt-1",
		EventName: "session.started",
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("code = %v, want FailedPrecondition (err=%v)", status.Code(err), err)
	}
}

func TestHandleEventNon2xxReturnsUnavailableAndRedactsSecret(t *testing.T) {
	t.Parallel()

	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte("invalid secret my-secret-token"))
	}))
	defer receiver.Close()

	srv := NewServer(Options{HTTPClient: receiver.Client()})
	_ = srv.Configure(context.Background(), configEntry(t, map[string]any{
		"url":    receiver.URL,
		"secret": "my-secret-token",
	}))

	_, err := srv.HandleEvent(context.Background(), &pluginv1.HandleEventRequest{
		EventId:   "evt-2",
		EventName: "session.stopped",
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("code = %v, want Unavailable (err=%v)", status.Code(err), err)
	}
	if strings.Contains(err.Error(), "my-secret-token") {
		t.Fatalf("error leaked secret: %v", err)
	}
	if !strings.Contains(err.Error(), "HTTP 401") {
		t.Fatalf("error should include HTTP status: %v", err)
	}
}

func TestTestConfigurationSuccessAndFailures(t *testing.T) {
	t.Parallel()

	var receivedEvent string
	var receivedSecret string
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedEvent = r.Header.Get("X-Silo-Event-Name")
		receivedSecret = r.Header.Get("X-Webhook-Secret")
		if receivedSecret != "expected" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("bad secret"))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()

	srv := NewServer(Options{HTTPClient: receiver.Client()})

	// Invalid URL
	resp, err := srv.TestConfiguration(context.Background(), &pluginv1.TestConfigurationRequest{
		Config: configEntry(t, map[string]any{"url": "ftp://example.com/webhook"}),
	})
	if err != nil {
		t.Fatalf("TestConfiguration returned err: %v", err)
	}
	if resp.GetOk() || !strings.Contains(resp.GetMessage(), "http") {
		t.Fatalf("expected invalid scheme failure, got %+v", resp)
	}

	// Valid URL + wrong secret
	resp, err = srv.TestConfiguration(context.Background(), &pluginv1.TestConfigurationRequest{
		Config: configEntry(t, map[string]any{"url": receiver.URL, "secret": "wrong"}),
	})
	if err != nil {
		t.Fatalf("TestConfiguration returned err: %v", err)
	}
	if resp.GetOk() || !strings.Contains(resp.GetMessage(), "HTTP 401") {
		t.Fatalf("expected 401 failure, got %+v", resp)
	}

	// Valid URL + matching secret
	resp, err = srv.TestConfiguration(context.Background(), &pluginv1.TestConfigurationRequest{
		Config: configEntry(t, map[string]any{"url": receiver.URL, "secret": "expected"}),
	})
	if err != nil {
		t.Fatalf("TestConfiguration returned err: %v", err)
	}
	if !resp.GetOk() {
		t.Fatalf("expected ok=true, got %+v", resp)
	}
	if receivedEvent != "plugin.test" {
		t.Errorf("receivedEvent = %q, want plugin.test", receivedEvent)
	}
}

func TestParseConfigClampsTimeout(t *testing.T) {
	t.Parallel()

	cfgLow := parseConfig(configEntry(t, map[string]any{"url": "http://localhost:3000/webhook", "timeout_seconds": 0}))
	if cfgLow.Timeout != time.Second {
		t.Fatalf("low timeout = %v, want 1s", cfgLow.Timeout)
	}

	cfgHigh := parseConfig(configEntry(t, map[string]any{"url": "http://localhost:3000/webhook", "timeout_seconds": 30}))
	if cfgHigh.Timeout != 9*time.Second {
		t.Fatalf("high timeout = %v, want 9s", cfgHigh.Timeout)
	}
}
