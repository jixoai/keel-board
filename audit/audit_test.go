package audit_test

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/jixoai/keel-board/audit"
	"github.com/jixoai/keel-board/sqliteadapter"
)

func TestAppendRecentAndTenantIsolation(t *testing.T) {
	t.Run("memory", func(t *testing.T) {
		testAppendRecentAndTenantIsolation(t, audit.NewMemory())
	})
	t.Run("sqlite", func(t *testing.T) {
		store, err := sqliteadapter.OpenAudit(t.Context(), sqliteadapter.AuditOptions{
			Path: filepath.Join(t.TempDir(), "audit.db"),
		})
		if err != nil {
			t.Fatalf("opening SQLite audit store: %v", err)
		}
		t.Cleanup(store.Close)
		testAppendRecentAndTenantIsolation(t, store)
	})
}

func testAppendRecentAndTenantIsolation(t *testing.T, store audit.Store) {
	t.Helper()
	ctx := t.Context()
	for _, tenant := range []string{"tenant-a", "tenant-a", "tenant-b"} {
		if _, err := store.Append(ctx, audit.Event{
			Tenant: tenant, Kind: audit.KindWebhookAccepted,
			Key: "slack", Platform: "slack", Status: audit.StatusAccepted,
			Detail: map[string]any{"http": 200},
		}); err != nil {
			t.Fatalf("append %s: %v", tenant, err)
		}
	}
	rows, err := store.Recent(ctx, "tenant-a", 10)
	if err != nil {
		t.Fatalf("recent: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("tenant-a rows = %d, want 2", len(rows))
	}
	if rows[0].ID <= rows[1].ID {
		t.Fatalf("rows aren't newest first: %d then %d", rows[0].ID, rows[1].ID)
	}
	other, err := store.Recent(ctx, "tenant-b", 10)
	if err != nil || len(other) != 1 || other[0].Tenant != "tenant-b" {
		t.Fatalf("tenant-b rows = %+v, %v", other, err)
	}
	// A limit clamps to the newest rows.
	limited, err := store.Recent(ctx, "tenant-a", 1)
	if err != nil || len(limited) != 1 || limited[0].ID != rows[0].ID {
		t.Fatalf("limited rows = %+v, %v", limited, err)
	}
}

func TestEventValidationRefusesUnboundedFields(t *testing.T) {
	cases := map[string]audit.Event{
		"no tenant":             {Kind: audit.KindWebhookAccepted},
		"tenant control":        {Tenant: "a\nb", Kind: audit.KindWebhookAccepted},
		"kind is a sentence":    {Tenant: "t", Kind: "the webhook was accepted"},
		"kind too long":         {Tenant: "t", Kind: strings.Repeat("a", 65)},
		"target has newline":    {Tenant: "t", Kind: audit.KindOutboxDead, Target: "slack:C1\nbody"},
		"target is a sentence":  {Tenant: "t", Kind: audit.KindOutboxDead, Target: "the deploy failed"},
		"target has a quote":    {Tenant: "t", Kind: audit.KindOutboxDead, Target: `slack:"C1"`},
		"detail nested":         {Tenant: "t", Kind: audit.KindWebhookAccepted, Detail: map[string]any{"body": map[string]any{"text": "secret"}}},
		"detail is a body":      {Tenant: "t", Kind: audit.KindWebhookAccepted, Detail: map[string]any{"body": "the deploy failed for everyone"}},
		"detail has a secret":   {Tenant: "t", Kind: audit.KindWebhookAccepted, Detail: map[string]any{"body": "token=SECRET"}},
		"detail long string":    {Tenant: "t", Kind: audit.KindWebhookAccepted, Detail: map[string]any{"body": strings.Repeat("x", 129)}},
		"detail bad key":        {Tenant: "t", Kind: audit.KindWebhookAccepted, Detail: map[string]any{"Message Body": "x"}},
		"attempts out of range": {Tenant: "t", Kind: audit.KindOutboxDead, Attempts: -1},
		"delivery is free text": {Tenant: "t", Kind: audit.KindOutboxRetry, DeliveryID: "two words"},
	}
	for name, event := range cases {
		if err := event.Validate(); err == nil {
			t.Fatalf("%s: validation accepted %+v", name, event)
		}
	}
	valid := audit.Event{
		Tenant: "tenant-a", Kind: audit.KindOutboxDead, Key: "slack",
		Platform: "slack", Target: "github:acme/web#12", DeliveryID: "delivery_abcd",
		Status: audit.StatusDead, Attempts: 5,
		Detail: map[string]any{
			"code": "rate_limited", "http": 429,
			"event": "slack:C0123:1727.9", "delivery": "8c1e2f3a-9527-4c31-ae42-7b30d1f09e55",
		},
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid event refused: %v", err)
	}
	if !audit.SafeToken("slack:C0123:1727.9") || audit.SafeToken("the deploy failed") {
		t.Fatal("SafeToken doesn't separate IDs from text")
	}
	if audit.SafeDeliveryID("123") || !audit.SafeDeliveryID("delivery_abcd") {
		t.Fatal("SafeDeliveryID doesn't keep numeric message IDs out")
	}
}
