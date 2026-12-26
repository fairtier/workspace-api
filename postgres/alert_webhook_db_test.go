package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/crypto"
	"github.com/fairtier/workspace-api/workspace"
)

// The failure webhook's row (migration 000028): the address encrypted at
// rest, a version that moves only when the address does, and conditional
// writes. Gated on TEST_DATABASE_URL like the other DB tests.
func TestAlertWebhook_StoreVersionsAndEncryption(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "awh")
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i + 7)
	}
	ring, err := crypto.NewAESEncryptor(key)
	if err != nil {
		t.Fatal(err)
	}
	r := &Repository{DB: f.r.DB, Encryptor: ring}
	t.Cleanup(func() { _, _ = r.DB.Exec(`DELETE FROM alert_webhooks WHERE customer_slug = $1`, f.slug) })

	if _, err := r.GetAlertWebhook(ctx, f.slug); !errors.Is(err, workspace.ErrAlertWebhookNotFound) {
		t.Fatalf("get of none: %v", err)
	}
	const addr = "https://hooks.example.com/services/T0/B0/s3cret"
	w := &workspace.AlertWebhook{CustomerSlug: f.slug, URL: addr, UpdatedBy: "alice"}
	v1, err := r.SetAlertWebhook(ctx, w, workspace.IfVersion(0))
	if err != nil {
		t.Fatal(err)
	}
	conflictAt(t, func() error { _, err := r.SetAlertWebhook(ctx, w, workspace.IfVersion(0)); return err }())

	var stored string
	if err := r.DB.QueryRow(`SELECT url FROM alert_webhooks WHERE customer_slug = $1`, f.slug).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(stored, "s3cret") || strings.Contains(stored, "hooks.example.com") {
		t.Fatalf("the address is stored in the clear: %q", stored)
	}

	// The same address again keeps the version.
	if v, err := r.SetAlertWebhook(ctx, w, workspace.IfVersion(v1)); err != nil || v != v1 {
		t.Fatalf("an unchanged save: version %d (was %d), %v", v, v1, err)
	}
	w.URL = addr + "2"
	v2, err := r.SetAlertWebhook(ctx, w, workspace.IfVersion(v1))
	if err != nil || v2 == v1 {
		t.Fatalf("a changed save: version %d, %v", v2, err)
	}
	got, err := r.GetAlertWebhook(ctx, f.slug)
	if err != nil || got.URL != addr+"2" || got.Version != v2 || got.UpdatedBy != "alice" {
		t.Fatalf("get: %+v, %v", got, err)
	}

	conflictAt(t, r.DeleteAlertWebhook(ctx, f.slug, workspace.IfVersion(v1)))
	conflictAt(t, r.DeleteAlertWebhook(ctx, f.slug, workspace.IfVersion(0)))
	if err := r.DeleteAlertWebhook(ctx, f.slug, workspace.IfVersion(v2)); err != nil {
		t.Fatal(err)
	}
	if err := r.DeleteAlertWebhook(ctx, f.slug, workspace.IfVersion(0)); err != nil {
		t.Fatalf("delete of none, expecting none: %v", err)
	}
	if _, err := r.SetAlertWebhook(ctx, w, workspace.IfVersion(v2)); conflictAt(t, err) != 0 {
		t.Fatal("an update of a deleted webhook names a current version")
	}
}
