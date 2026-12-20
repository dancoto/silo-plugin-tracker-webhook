package main

import (
	"testing"

	"github.com/Silo-Server/silo-plugin-sdk/pkg/pluginsdk/events"
	"github.com/Silo-Server/silo-plugin-sdk/pkg/pluginsdk/manifest"
)

func TestManifestIsValidAndSubscriptionsMatchCatalog(t *testing.T) {
	t.Parallel()

	parsed, err := manifest.Load(manifestJSON)
	if err != nil {
		t.Fatalf("load manifest: %v", err)
	}
	if parsed.GetPluginId() != "dancoto.tracker.webhook" || parsed.GetVersion() == "" {
		t.Fatalf("unexpected plugin id/version: %q %q", parsed.GetPluginId(), parsed.GetVersion())
	}
	if !manifest.SupportsConfigurationCheck(parsed) {
		t.Fatalf("expected manifest to declare configuration_check: true")
	}

	if problems := manifest.SubscriptionProblems(parsed); len(problems) != 0 {
		t.Fatalf("manifest subscription problems: %v", problems)
	}

	caps := parsed.GetCapabilities()
	if len(caps) != 1 {
		t.Fatalf("capabilities = %d, want 1", len(caps))
	}
	if caps[0].GetType() != "event_consumer.v1" || caps[0].GetId() != "tracker-webhook" {
		t.Fatalf("unexpected capability: %q %q", caps[0].GetType(), caps[0].GetId())
	}

	wantSubs := map[string]bool{
		events.SessionStarted:        false,
		events.SessionStopped:        false,
		events.CatalogLibraryChanged: false,
		events.CatalogItemChanged:    false,
	}
	for _, sub := range caps[0].GetSubscriptions() {
		if _, ok := wantSubs[sub]; !ok {
			t.Errorf("unexpected subscription %q", sub)
		}
		wantSubs[sub] = true
	}
	for sub, found := range wantSubs {
		if !found {
			t.Errorf("missing expected subscription %q", sub)
		}
	}
}

func TestManifestGlobalConfigSchema(t *testing.T) {
	t.Parallel()

	parsed, err := manifest.Load(manifestJSON)
	if err != nil {
		t.Fatalf("load manifest: %v", err)
	}
	schemas := parsed.GetGlobalConfigSchema()
	if len(schemas) != 1 || schemas[0].GetKey() != "webhook" || !schemas[0].GetRequired() {
		t.Fatalf("unexpected global config schemas: %v", schemas)
	}
	fields := schemas[0].GetAdminForm().GetFields()
	if len(fields) != 3 {
		t.Fatalf("fields = %d, want 3", len(fields))
	}
	if fields[0].GetKey() != "url" || !fields[0].GetRequired() || fields[0].GetSecret() {
		t.Fatalf("unexpected url field: %v", fields[0])
	}
	if fields[1].GetKey() != "secret" || fields[1].GetRequired() || !fields[1].GetSecret() {
		t.Fatalf("unexpected secret field: %v", fields[1])
	}
	if fields[2].GetKey() != "timeout_seconds" || fields[2].GetRequired() {
		t.Fatalf("unexpected timeout_seconds field: %v", fields[2])
	}
}
