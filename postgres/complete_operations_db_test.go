package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// Workspace as code, step 3: the reads and versions migration 000026 adds.
// Gated on TEST_DATABASE_URL like the other DB tests.

// A pipeline's read names its connection by slug.
func TestCompleteOperations_PipelineConnectionSlug(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "co-conn")
	c := &workspace.Connection{ID: "c-" + f.slug, CustomerSlug: f.slug, Type: "google", Name: "finance", DisplayName: "Finance", Status: "active", Credentials: []byte(`{"refresh_token":"rt"}`)}
	if err := f.r.CreateConnection(ctx, c); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = f.r.DB.Exec(`DELETE FROM pipelines WHERE customer_slug = $1`, f.slug)
		_, _ = f.r.DB.Exec(`DELETE FROM connections WHERE customer_slug = $1`, f.slug)
	})
	now := time.Now()
	p := &workspace.Pipeline{
		CustomerSlug: f.slug, Name: "sheet", DisplayName: "sheet", SourceType: "google_sheets",
		SourceConfig:      []byte(`{"spreadsheet_url_or_id":"abc","range_names":["Sheet1"]}`),
		SourceCredentials: []byte(`{"oauth":{"connection_id":"` + c.ID + `"}}`),
		DatasetName:       "raw_sheet", Enabled: true, CreatedAt: now, UpdatedAt: now,
	}
	if err := f.r.CreatePipeline(ctx, p); err != nil {
		t.Fatal(err)
	}
	if p.ConnectionID != c.ID || p.ConnectionName != "finance" {
		t.Fatalf("create returned connection %q/%q", p.ConnectionID, p.ConnectionName)
	}
	got, err := f.r.GetPipeline(ctx, p.ID)
	if err != nil || got.ConnectionName != "finance" {
		t.Fatalf("get: %+v, %v", got, err)
	}
	list, err := f.r.ListPipelinesByCustomer(ctx, f.slug)
	if err != nil || len(list) != 1 || list[0].ConnectionName != "finance" {
		t.Fatalf("list: %+v, %v", list, err)
	}

	// A reconnect is conditional on the version.
	_, err = f.r.ReauthorizeConnection(ctx, f.slug, c.ID, []byte(`{"refresh_token":"new"}`), workspace.IfVersion(c.Version+1000))
	conflictAt(t, err)
	v, err := f.r.ReauthorizeConnection(ctx, f.slug, c.ID, []byte(`{"refresh_token":"new"}`), workspace.IfVersion(c.Version))
	if err != nil || v == c.Version {
		t.Fatalf("reauthorize: version %d, %v", v, err)
	}
	if _, err := f.r.ReauthorizeConnection(ctx, f.slug, "c-gone", []byte(`{}`), workspace.IfVersion(1)); !errors.Is(err, workspace.ErrConnectionNotFound) {
		t.Fatalf("reauthorize of none: err = %v", err)
	}
}

// The storage credential's fingerprint is part of the warehouse's label: a
// rotation moves its version; a deleted warehouse's label goes.
func TestCompleteOperations_WarehouseFingerprint(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "co-wh")
	t.Cleanup(func() { _, _ = f.r.DB.Exec(`DELETE FROM warehouses WHERE customer_slug = $1`, f.slug) })
	w := core.Warehouse{ID: "w-" + f.slug, Name: "ext", DisplayName: "ext", CredentialFingerprint: "fp1"}
	v1, err := f.r.SetWarehouseLabel(ctx, f.slug, w, workspace.IfVersion(0))
	if err != nil {
		t.Fatal(err)
	}
	labels, _ := f.r.ListWarehouseLabels(ctx, f.slug)
	if labels[w.ID].CredentialFingerprint != "fp1" || labels[w.ID].Version != v1 {
		t.Fatalf("label = %+v", labels[w.ID])
	}
	if v, err := f.r.SetWarehouseLabel(ctx, f.slug, w, workspace.IfVersion(v1)); err != nil || v != v1 {
		t.Fatalf("an unchanged label: version %d (was %d), %v", v, v1, err)
	}
	w.CredentialFingerprint = "fp2"
	v2, err := f.r.SetWarehouseLabel(ctx, f.slug, w, workspace.IfVersion(v1))
	if err != nil || v2 == v1 {
		t.Fatalf("rotation: version %d, %v", v2, err)
	}
	_, err = f.r.SetWarehouseLabel(ctx, f.slug, w, workspace.IfVersion(v1))
	conflictAt(t, err)
	conflictAt(t, f.r.DeleteWarehouseLabel(ctx, f.slug, w.ID, workspace.IfVersion(v1)))
	if err := f.r.DeleteWarehouseLabel(ctx, f.slug, w.ID, workspace.IfVersion(v2)); err != nil {
		t.Fatal(err)
	}
	if err := f.r.DeleteWarehouseLabel(ctx, f.slug, w.ID, workspace.IfVersion(0)); err != nil {
		t.Fatalf("delete of none, expecting none: %v", err)
	}
	if labels, _ := f.r.ListWarehouseLabels(ctx, f.slug); len(labels) != 0 {
		t.Fatalf("labels after delete = %v", labels)
	}
}

func TestCompleteOperations_OAuthClientVersions(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "co-oauth")
	t.Cleanup(func() { _, _ = f.r.DB.Exec(`DELETE FROM customer_oauth_clients WHERE customer_slug = $1`, f.slug) })
	c := &workspace.OAuthClient{CustomerSlug: f.slug, Provider: "google", ClientID: "cid", ClientSecret: "s1", UpdatedBy: "alice"}

	v1, err := f.r.UpsertOAuthClient(ctx, c, workspace.IfVersion(0))
	if err != nil || v1 == 0 {
		t.Fatalf("first: version %d, %v", v1, err)
	}
	_, err = f.r.UpsertOAuthClient(ctx, c, workspace.IfVersion(0))
	if conflictAt(t, err) != v1 {
		t.Fatal("a second first pair was not refused with the current version")
	}
	// The same pair saved again, by someone else, is no change.
	c.UpdatedBy = "bob"
	if v, err := f.r.UpsertOAuthClient(ctx, c, workspace.IfVersion(v1)); err != nil || v != v1 {
		t.Fatalf("same pair: version %d (was %d), %v", v, v1, err)
	}
	c.ClientSecret = "s2"
	v2, err := f.r.UpsertOAuthClient(ctx, c, workspace.IfVersion(v1))
	if err != nil || v2 == v1 {
		t.Fatalf("new secret: version %d, %v", v2, err)
	}
	got, err := f.r.GetOAuthClient(ctx, f.slug, "google")
	if err != nil || got.Version != v2 || got.ClientSecret != "s2" {
		t.Fatalf("get = %+v, %v", got, err)
	}
	conflictAt(t, f.r.DeleteOAuthClient(ctx, f.slug, "google", workspace.IfVersion(v1)))
	conflictAt(t, f.r.DeleteOAuthClient(ctx, f.slug, "google", workspace.IfVersion(0)))
	if err := f.r.DeleteOAuthClient(ctx, f.slug, "google", workspace.IfVersion(v2)); err != nil {
		t.Fatal(err)
	}
	if err := f.r.DeleteOAuthClient(ctx, f.slug, "google", workspace.IfVersion(0)); err != nil {
		t.Fatalf("delete of none, expecting none: %v", err)
	}
	if err := f.r.DeleteOAuthClient(ctx, f.slug, "google", workspace.Precondition{}); err != nil {
		t.Fatalf("delete of none: %v", err)
	}
	if _, err := f.r.UpsertOAuthClient(ctx, c, workspace.IfVersion(v2)); conflictAt(t, err) != 0 {
		t.Fatal("an update of a pair that is gone was not refused at 0")
	}
}

func TestCompleteOperations_PushMirrorRecords(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "co-mirror")
	t.Cleanup(func() { _, _ = f.r.DB.Exec(`DELETE FROM push_mirrors WHERE customer_slug = $1`, f.slug) })
	if rec, err := f.r.GetPushMirrorRecord(ctx, f.slug, "rill"); err != nil || rec != nil {
		t.Fatalf("none: %+v, %v", rec, err)
	}
	rec := workspace.PushMirrorRecord{RemoteURL: "https://github.com/acme/a.git", RemoteUsername: "acme", PasswordFingerprint: "fp1"}
	v1, err := f.r.SetPushMirrorRecord(ctx, f.slug, "rill", rec, workspace.IfVersion(0))
	if err != nil || v1 == 0 {
		t.Fatalf("first: version %d, %v", v1, err)
	}
	_, err = f.r.SetPushMirrorRecord(ctx, f.slug, "rill", rec, workspace.IfVersion(0))
	conflictAt(t, err)
	rec.PasswordFingerprint = "fp2"
	v2, err := f.r.SetPushMirrorRecord(ctx, f.slug, "rill", rec, workspace.IfVersion(v1))
	if err != nil || v2 == v1 {
		t.Fatalf("rotation: version %d, %v", v2, err)
	}
	got, err := f.r.GetPushMirrorRecord(ctx, f.slug, "rill")
	if err != nil || got.Version != v2 || got.RemoteUsername != "acme" || got.PasswordFingerprint != "fp2" {
		t.Fatalf("get = %+v, %v", got, err)
	}
	if other, _ := f.r.GetPushMirrorRecord(ctx, f.slug, "transformations"); other != nil {
		t.Fatalf("another repo's record = %+v", other)
	}
	conflictAt(t, f.r.DeletePushMirrorRecord(ctx, f.slug, "rill", workspace.IfVersion(v1)))
	if err := f.r.DeletePushMirrorRecord(ctx, f.slug, "rill", workspace.IfVersion(v2)); err != nil {
		t.Fatal(err)
	}
	if err := f.r.DeletePushMirrorRecord(ctx, f.slug, "rill", workspace.IfVersion(0)); err != nil {
		t.Fatalf("delete of none, expecting none: %v", err)
	}
	// A version is never handed out twice, not even to a record made again.
	v3, err := f.r.SetPushMirrorRecord(ctx, f.slug, "rill", rec, workspace.Precondition{})
	if err != nil || v3 <= v2 {
		t.Fatalf("made again: version %d (was %d), %v", v3, v2, err)
	}
}

// Rollback: 000026's down drops only what it added; the pairs and labels an
// older release reads stay, and going up again works.
func TestCompleteOperations_Down(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "co-down")
	t.Cleanup(func() {
		if err := Migrate(f.r.DB); err != nil {
			t.Errorf("migrate back up: %v", err)
		}
		_, _ = f.r.DB.Exec(`DELETE FROM customer_oauth_clients WHERE customer_slug = $1`, f.slug)
		_, _ = f.r.DB.Exec(`DELETE FROM warehouses WHERE customer_slug = $1`, f.slug)
	})
	if _, err := f.r.UpsertOAuthClient(ctx, &workspace.OAuthClient{CustomerSlug: f.slug, Provider: "google", ClientID: "cid", ClientSecret: "s"}, workspace.Precondition{}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.r.SetWarehouseLabel(ctx, f.slug, core.Warehouse{ID: "w-" + f.slug, Name: "ext", DisplayName: "External", CredentialFingerprint: "fp"}, workspace.Precondition{}); err != nil {
		t.Fatal(err)
	}
	migrateTo(t, f.r.DB, 25)
	var n int
	if err := f.r.DB.QueryRowContext(ctx, `SELECT count(*) FROM customer_oauth_clients WHERE customer_slug = $1`, f.slug).Scan(&n); err != nil || n != 1 {
		t.Fatalf("oauth pairs after down = %d, %v", n, err)
	}
	var display string
	if err := f.r.DB.QueryRowContext(ctx, `SELECT display_name FROM warehouses WHERE customer_slug = $1`, f.slug).Scan(&display); err != nil || display != "External" {
		t.Fatalf("label after down = %q, %v", display, err)
	}
	if err := f.r.DB.QueryRowContext(ctx, `SELECT count(*) FROM information_schema.tables WHERE table_name = 'push_mirrors'`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("push_mirrors after down: %d, %v", n, err)
	}
	if err := Migrate(f.r.DB); err != nil {
		t.Fatal(err)
	}
	got, err := f.r.GetOAuthClient(ctx, f.slug, "google")
	if err != nil || got.Version == 0 {
		t.Fatalf("pair after up again = %+v, %v; want a version", got, err)
	}
}

// An update's answer carries the box-managed credential file's state, so its
// fingerprint equals a Get's.
func TestCompleteOperations_UpdateKeepsExternalCredentials(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "co-ext")
	p := f.pipeline(t, "orders")
	t.Cleanup(func() { _, _ = f.r.DB.Exec(`DELETE FROM pipelines WHERE customer_slug = $1`, f.slug) })
	if _, err := f.r.DB.ExecContext(ctx, `UPDATE pipelines SET credentials_external = true, credentials_external_sha = 'abc123' WHERE id = $1`, p.ID); err != nil {
		t.Fatal(err)
	}
	p.Schedule = "0 3 * * *"
	if err := f.r.UpdatePipeline(ctx, p); err != nil {
		t.Fatal(err)
	}
	got, err := f.r.GetPipeline(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !p.CredentialsExternal || p.CredentialsExternalSHA != "abc123" || got.CredentialsExternalSHA != p.CredentialsExternalSHA {
		t.Fatalf("update answered external=%v sha=%q; get sha=%q", p.CredentialsExternal, p.CredentialsExternalSHA, got.CredentialsExternalSHA)
	}
}
