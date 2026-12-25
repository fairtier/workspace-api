package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// Migration 000021: a pipeline's connection in its own column, written from
// the credentials' oauth.connection_id on every write, filled at start for
// rows written before it, and the guard of a connection's delete.

func (f *mirrorFixture) connection(t *testing.T, id, name string) {
	t.Helper()
	if err := f.r.CreateConnection(context.Background(), &workspace.Connection{
		ID: id, CustomerSlug: f.slug, Type: workspace.ConnectionTypeGoogle,
		Name: workspace.DerivePipelineName(name), DisplayName: name, Status: "active",
		Credentials: json.RawMessage(`{"refresh_token":"1//r","email":"` + name + `","client_id":"cid"}`),
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = f.r.DB.Exec(`DELETE FROM connections WHERE id = $1`, id) })
}

func (f *mirrorFixture) sheetsPipeline(t *testing.T, name, connectionID string) *workspace.Pipeline {
	t.Helper()
	now := time.Now()
	p := &workspace.Pipeline{
		CustomerSlug: f.slug, Name: name, DisplayName: name, SourceType: "google_sheets",
		SourceConfig:      json.RawMessage(`{"range_names":["Sheet1!A1:D"],"spreadsheet_url_or_id":"1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms"}`),
		SourceCredentials: json.RawMessage(`{"oauth":{"connection_id":"` + connectionID + `"}}`),
		DatasetName:       "raw_" + strings.ReplaceAll(name, "-", "_"), Enabled: true, CreatedAt: now, UpdatedAt: now,
	}
	if err := f.r.CreatePipeline(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestPipelineConnectionColumn_WrittenAndRead(t *testing.T) {
	ctx := context.Background()
	f := newMirrorFixture(t, "pconn")
	id1, id2 := "c1-"+f.slug, "c2-"+f.slug
	f.connection(t, id1, "me@example.com")
	f.connection(t, id2, "team@example.com")

	p := f.sheetsPipeline(t, "budget", id1)
	if p.ConnectionID != id1 {
		t.Fatalf("create returned connection %q, want %q", p.ConnectionID, id1)
	}
	listed, err := f.r.ListPipelinesByCustomer(ctx, f.slug)
	if err != nil || len(listed) != 1 || listed[0].ConnectionID != id1 {
		t.Fatalf("list = %+v, %v; want the connection without credentials", listed, err)
	}

	// An update follows the credentials; one naming a connection the
	// workspace does not have stores none.
	p.SourceCredentials = json.RawMessage(`{"oauth":{"connection_id":"` + id2 + `"}}`)
	p.UpdatedAt = time.Now()
	if err := f.r.UpdatePipeline(ctx, p); err != nil || p.ConnectionID != id2 {
		t.Fatalf("update: %v, connection %q", err, p.ConnectionID)
	}
	p.SourceCredentials = json.RawMessage(`{"oauth":{"connection_id":"elsewhere"}}`)
	if err := f.r.UpdatePipeline(ctx, p); err != nil || p.ConnectionID != "" {
		t.Fatalf("update to an unknown connection: %v, connection %q", err, p.ConnectionID)
	}
	got, err := f.r.GetPipeline(ctx, p.ID)
	if err != nil || got.ConnectionID != "" {
		t.Fatalf("get = %+v, %v", got, err)
	}
	// The credentials keep the reference, for a release without the column.
	if workspace.CredentialConnectionRef(got.SourceType, got.SourceCredentials) != "elsewhere" {
		t.Errorf("credentials lost their reference: %s", got.SourceCredentials)
	}

	// The render names it from the column, with no credentials reader.
	p.SourceCredentials = json.RawMessage(`{"oauth":{"connection_id":"` + id1 + `"}}`)
	if err := f.r.UpdatePipeline(ctx, p); err != nil {
		t.Fatal(err)
	}
	f.pipes.Connections = f.r
	if err := f.pipes.SyncCustomer(ctx, f.slug, nil); err != nil {
		t.Fatal(err)
	}
	// By its name (migration 000022), never its display name.
	if c := f.git.repo("pipelines")["pipelines/budget.yaml"]; !strings.Contains(c, "\nconnection: me-example-com\n") {
		t.Errorf("rendered file:\n%s", c)
	}
}

func TestPipelineConnectionColumn_FilledAtStart(t *testing.T) {
	ctx := context.Background()
	f := newMirrorFixture(t, "pconnsync")
	id := "c-" + f.slug
	f.connection(t, id, "me@example.com")
	p := f.sheetsPipeline(t, "budget", id)
	// As a release before the column left it.
	if _, err := f.r.DB.ExecContext(ctx, `UPDATE pipelines SET connection_id = NULL WHERE id = $1`, p.ID); err != nil {
		t.Fatal(err)
	}
	n, err := f.r.SyncPipelineConnections(ctx, slog.New(slog.DiscardHandler))
	if err != nil || n < 1 {
		t.Fatalf("sync = %d, %v", n, err)
	}
	if got, _ := f.r.GetPipeline(ctx, p.ID); got.ConnectionID != id {
		t.Fatalf("connection after sync = %q, want %q", got.ConnectionID, id)
	}
	if _, err := f.r.SyncPipelineConnections(ctx, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	var stillSame string
	if err := f.r.DB.QueryRowContext(ctx, `SELECT connection_id FROM pipelines WHERE id = $1`, p.ID).Scan(&stillSame); err != nil || stillSame != id {
		t.Fatalf("second sync changed it: %q, %v", stillSame, err)
	}
}

func TestPipelineConnectionColumn_DeleteGuard(t *testing.T) {
	ctx := context.Background()
	f := newMirrorFixture(t, "pconndel")
	id := "c-" + f.slug
	f.connection(t, id, "me@example.com")
	p := f.sheetsPipeline(t, "budget", id)

	if err := f.r.DeleteConnection(ctx, f.slug, id, workspace.Precondition{}); !errors.Is(err, workspace.ErrConnectionInUse) {
		t.Fatalf("delete while a live pipeline uses it: err = %v", err)
	}
	if err := f.r.ArchivePipeline(ctx, p.ID, time.Now(), workspace.Precondition{}); err != nil {
		t.Fatal(err)
	}
	if err := f.r.DeleteConnection(ctx, f.slug, id, workspace.Precondition{}); err != nil {
		t.Fatalf("delete once only an archived pipeline used it: %v", err)
	}
	got, err := f.r.GetPipelineIncludingArchived(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.ConnectionID != "" || got.UnresolvedConnection != "me-example-com" {
		t.Errorf("archived pipeline: connection %q, unresolved %q; want none and the name kept", got.ConnectionID, got.UnresolvedConnection)
	}
}

// Rollback: the down migration drops the column, and the credentials still
// name the connection, which is where a release before it reads it.
func TestPipelineConnectionColumn_Down(t *testing.T) {
	ctx := context.Background()
	f := newMirrorFixture(t, "pconndown")
	id := "c-" + f.slug
	f.connection(t, id, "me@example.com")
	p := f.sheetsPipeline(t, "budget", id)
	t.Cleanup(func() {
		if err := Migrate(f.r.DB); err != nil {
			t.Errorf("migrate back up: %v", err)
		}
	})
	migrateTo(t, f.r.DB, 20)
	var stored string
	if err := f.r.DB.QueryRowContext(ctx, `SELECT source_credentials FROM pipelines WHERE id = $1`, p.ID).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	creds, err := f.r.decryptCredentials(stored)
	if err != nil || workspace.CredentialConnectionRef(p.SourceType, creds) != id {
		t.Fatalf("credentials after down: %s, %v", creds, err)
	}
	if err := Migrate(f.r.DB); err != nil {
		t.Fatal(err)
	}
	if n, err := f.r.SyncPipelineConnections(ctx, slog.New(slog.DiscardHandler)); err != nil || n < 1 {
		t.Fatalf("sync after up again = %d, %v", n, err)
	}
}

// An unarchive in flight when the connection's delete starts keeps the same
// connection_id, so it takes no lock on the connection: the delete has to
// wait on the pipeline row and refuse once the pipeline is live again.
func TestPipelineConnectionColumn_DeleteWaitsForAnUnarchive(t *testing.T) {
	ctx := context.Background()
	f := newMirrorFixture(t, "pconnrace")
	id := "c-" + f.slug
	f.connection(t, id, "me@example.com")
	p := f.sheetsPipeline(t, "budget", id)
	if err := f.r.ArchivePipeline(ctx, p.ID, time.Now(), workspace.Precondition{}); err != nil {
		t.Fatal(err)
	}

	tx, err := f.r.DB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx,
		`UPDATE pipelines SET archived_at = NULL, connection_id = $2 WHERE id = $1`, p.ID, id); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- f.r.DeleteConnection(ctx, f.slug, id, workspace.Precondition{}) }()
	select {
	case err := <-done:
		t.Fatalf("delete did not wait for the unarchive: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, workspace.ErrConnectionInUse) {
		t.Fatalf("delete after the unarchive: err = %v, want ErrConnectionInUse", err)
	}
	got, err := f.r.GetPipeline(ctx, p.ID)
	if err != nil || got.ConnectionID != id || got.UnresolvedConnection != "" {
		t.Fatalf("pipeline = %+v, %v; want it live on the connection", got, err)
	}
}
