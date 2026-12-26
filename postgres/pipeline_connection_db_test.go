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

// Migration 000021: a pipeline's connection in its own column, the source
// of truth for which connection it uses: written from the reference the
// credentials carry on every write, read back into them on every read,
// filled at start for rows written before it, and the guard of a
// connection's delete.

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
	// The stored credentials keep what was written; a read takes the
	// column's word, which is none.
	if workspace.CredentialConnectionRef(got.SourceType, got.SourceCredentials) != "" {
		t.Errorf("read a reference the column does not have: %s", got.SourceCredentials)
	}
	if c := f.storedCredentials(t, p.ID); workspace.CredentialConnectionRef(got.SourceType, json.RawMessage(c)) != "elsewhere" {
		t.Errorf("stored credentials: %s", c)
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

// storeRawCredentials overwrites a pipeline's stored credentials, encrypted
// as the store encrypts them, and touches nothing else: the row as another
// release left it.
func (f *mirrorFixture) storeRawCredentials(t *testing.T, id workspace.PipelineID, creds string) {
	t.Helper()
	enc, err := f.r.encryptCredentials(json.RawMessage(creds))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.r.DB.Exec(`UPDATE pipelines SET source_credentials = $2 WHERE id = $1`, id, enc); err != nil {
		t.Fatal(err)
	}
}

func (f *mirrorFixture) storedCredentials(t *testing.T, id workspace.PipelineID) string {
	t.Helper()
	var stored string
	if err := f.r.DB.QueryRow(`SELECT source_credentials FROM pipelines WHERE id = $1`, id).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	creds, err := f.r.decryptCredentials(stored)
	if err != nil {
		t.Fatal(err)
	}
	return string(creds)
}

func (f *mirrorFixture) pipelineVersion(t *testing.T, id workspace.PipelineID) int64 {
	t.Helper()
	var v int64
	if err := f.r.DB.QueryRow(`SELECT version FROM pipelines WHERE id = $1`, id).Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

func (f *mirrorFixture) columnConnection(t *testing.T, id workspace.PipelineID) string {
	t.Helper()
	var conn string
	if err := f.r.DB.QueryRow(`SELECT COALESCE(connection_id, '') FROM pipelines WHERE id = $1`, id).Scan(&conn); err != nil {
		t.Fatal(err)
	}
	return conn
}

// The column is the source of truth: a row whose credentials lost the
// oauth.connection_id copy (as a release that stops writing it leaves them)
// keeps its connection on every read, the poll and the credential render
// included, through the startup sync and through a save that keeps the
// credentials, which writes the copy back.
func TestPipelineConnectionColumn_TruthWithoutCopy(t *testing.T) {
	ctx := context.Background()
	f := newMirrorFixture(t, "pconntruth")
	id := "c-" + f.slug
	f.connection(t, id, "me@example.com")
	if _, err := f.r.UpsertOAuthClient(ctx, &workspace.OAuthClient{
		CustomerSlug: f.slug, Provider: workspace.OAuthProviderGoogle, ClientID: "cid", ClientSecret: "csecret", UpdatedAt: time.Now(),
	}, workspace.Precondition{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = f.r.DB.Exec(`DELETE FROM customer_oauth_clients WHERE customer_slug = $1`, f.slug) })

	sheets := f.sheetsPipeline(t, "budget", id)
	now := time.Now()
	drive := &workspace.Pipeline{
		CustomerSlug: f.slug, Name: "invoices", DisplayName: "invoices", SourceType: "duckdb",
		SourceConfig:      json.RawMessage(`{"extension":"gdrive","tables":[{"name":"invoices","query":"SELECT 1"}]}`),
		SourceCredentials: json.RawMessage(`{"oauth":{"connection_id":"` + id + `"},"secrets":{"k":"v"}}`),
		DatasetName:       "raw_invoices", Enabled: true, CreatedAt: now, UpdatedAt: now,
	}
	if err := f.r.CreatePipeline(ctx, drive); err != nil {
		t.Fatal(err)
	}
	if drive.ConnectionID != id {
		t.Fatalf("duckdb create: connection %q", drive.ConnectionID)
	}
	f.storeRawCredentials(t, sheets.ID, `{}`)
	f.storeRawCredentials(t, drive.ID, `{"secrets":{"k":"v"}}`)

	for _, p := range []*workspace.Pipeline{sheets, drive} {
		got, err := f.r.GetPipeline(ctx, p.ID)
		if err != nil {
			t.Fatal(err)
		}
		if ref := workspace.CredentialConnectionRef(got.SourceType, got.SourceCredentials); ref != id || got.ConnectionID != id {
			t.Fatalf("%s read: ref %q, column %q, credentials %s", p.Name, ref, got.ConnectionID, got.SourceCredentials)
		}
	}
	if got, _ := f.r.GetPipeline(ctx, drive.ID); !strings.Contains(string(got.SourceCredentials), `"secrets":{"k":"v"}`) {
		t.Errorf("duckdb read lost the credentials beside the reference: %s", got.SourceCredentials)
	}

	// The render reads the same.
	creds, err := f.r.ListPipelineCredentialsByCustomer(ctx, f.slug)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range []*workspace.Pipeline{sheets, drive} {
		if ref := workspace.CredentialConnectionRef(p.SourceType, creds[p.ID]); ref != id {
			t.Errorf("render credentials of %s: %s", p.Name, creds[p.ID])
		}
	}

	// The poll resolves the connection's token for both.
	svc := &workspace.PipelineService{
		Workspaces: f.pipes.Workspaces, Pipelines: f.r, Connections: f.r, OAuthClients: f.r,
		Logger: slog.New(slog.DiscardHandler),
	}
	served, err := svc.GetEnabledPipelines(ctx, f.slug)
	if err != nil {
		t.Fatal(err)
	}
	if len(served) != 2 {
		t.Fatalf("poll served %d pipelines", len(served))
	}
	for _, p := range served {
		got := string(p.SourceCredentials)
		want := `"refresh_token":"1//r"`
		if p.SourceType == "duckdb" {
			want = `"REFRESH_TOKEN":"1//r"`
		}
		if !strings.Contains(got, want) || !strings.Contains(strings.ToLower(got), `"client_secret":"csecret"`) {
			t.Errorf("poll served %s without the connection's token: %s", p.Name, got)
		}
	}

	// A save that keeps the credentials keeps the connection and writes the
	// copy back, for a rollback to a release that reads it.
	got, err := f.r.GetPipeline(ctx, sheets.ID)
	if err != nil {
		t.Fatal(err)
	}
	got.Schedule = "0 6 * * *"
	got.UpdatedAt = time.Now()
	if err := f.r.UpdatePipeline(ctx, got); err != nil || got.ConnectionID != id {
		t.Fatalf("update: %v, connection %q", err, got.ConnectionID)
	}
	if c := f.storedCredentials(t, sheets.ID); workspace.CredentialConnectionRef("google_sheets", json.RawMessage(c)) != id {
		t.Errorf("stored credentials after the save: %s, want the copy back", c)
	}

	// The startup sync leaves the column alone and writes the copy back
	// into a row no save has reached, so a rollback further, to a release
	// whose sync reads the copy, finds it; once in step, it changes nothing.
	f.storeRawCredentials(t, sheets.ID, `{}`)
	before := f.pipelineVersion(t, drive.ID)
	if n, err := f.r.SyncPipelineConnections(ctx, slog.New(slog.DiscardHandler)); err != nil || n != 2 {
		t.Fatalf("sync = %d, %v; want both copies restored", n, err)
	}
	for _, p := range []*workspace.Pipeline{sheets, drive} {
		if c := f.columnConnection(t, p.ID); c != id {
			t.Fatalf("sync cleared %s's connection: %q", p.Name, c)
		}
		if c := f.storedCredentials(t, p.ID); workspace.CredentialConnectionRef(p.SourceType, json.RawMessage(c)) != id {
			t.Errorf("%s stored credentials after the sync: %s", p.Name, c)
		}
	}
	if c := f.storedCredentials(t, drive.ID); !strings.Contains(c, `"secrets":{"k":"v"}`) {
		t.Errorf("the sync lost the duckdb credentials beside the copy: %s", c)
	}
	if f.pipelineVersion(t, drive.ID) == before {
		t.Errorf("restoring the copy did not move the version")
	}
	if n, err := f.r.SyncPipelineConnections(ctx, slog.New(slog.DiscardHandler)); err != nil || n != 0 {
		t.Fatalf("second sync = %d, %v; want nothing", n, err)
	}

	// And the file still names it.
	f.pipes.Connections = f.r
	if err := f.pipes.SyncCustomer(ctx, f.slug, nil); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"pipelines/budget.yaml", "pipelines/invoices.yaml"} {
		if c := f.git.repo("pipelines")[path]; !strings.Contains(c, "\nconnection: me-example-com\n") {
			t.Errorf("%s:\n%s", path, c)
		}
	}
}

// A copy the column does not back is not read: a row with no connection_id
// whose credentials still name a connection (one deleted since, or written
// past a delete) reads with no reference, and the sync fills the column
// only from a copy naming a connection the workspace has (a row written
// before the column), never clearing or replacing one; a copy naming
// another connection than the column is rewritten to the column's.
func TestPipelineConnectionColumn_CopyNotRead(t *testing.T) {
	ctx := context.Background()
	f := newMirrorFixture(t, "pconncopy")
	id1, id2 := "c1-"+f.slug, "c2-"+f.slug
	f.connection(t, id1, "me@example.com")
	f.connection(t, id2, "team@example.com")
	p := f.sheetsPipeline(t, "budget", id1)

	// A stale copy beside a NULL column.
	f.storeRawCredentials(t, p.ID, `{"oauth":{"connection_id":"gone-`+f.slug+`"}}`)
	if _, err := f.r.DB.Exec(`UPDATE pipelines SET connection_id = NULL WHERE id = $1`, p.ID); err != nil {
		t.Fatal(err)
	}
	got, err := f.r.GetPipeline(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.HasCredentials() || got.ConnectionID != "" {
		t.Fatalf("read a stale copy: credentials %s, connection %q", got.SourceCredentials, got.ConnectionID)
	}
	if n, err := f.r.SyncPipelineConnections(ctx, slog.New(slog.DiscardHandler)); err != nil || n != 0 {
		t.Fatalf("sync of a copy naming no connection = %d, %v", n, err)
	}

	// A copy naming another connection than the column: the column wins,
	// on a read and through the sync.
	f.storeRawCredentials(t, p.ID, `{"oauth":{"connection_id":"`+id2+`"}}`)
	if _, err := f.r.DB.Exec(`UPDATE pipelines SET connection_id = $2 WHERE id = $1`, p.ID, id1); err != nil {
		t.Fatal(err)
	}
	if got, _ := f.r.GetPipeline(ctx, p.ID); workspace.CredentialConnectionRef(got.SourceType, got.SourceCredentials) != id1 {
		t.Fatalf("read the copy over the column: %s", got.SourceCredentials)
	}
	// The sync keeps the column and writes the copy in step with it.
	if n, err := f.r.SyncPipelineConnections(ctx, slog.New(slog.DiscardHandler)); err != nil || n != 1 || f.columnConnection(t, p.ID) != id1 {
		t.Fatalf("sync replaced the column: %d, %v, %q", n, err, f.columnConnection(t, p.ID))
	}
	if c := f.storedCredentials(t, p.ID); workspace.CredentialConnectionRef(p.SourceType, json.RawMessage(c)) != id1 {
		t.Errorf("copy after the sync: %s", c)
	}

	// An embedded token is the pipeline's own credential, not a reference:
	// a NULL column leaves it.
	f.storeRawCredentials(t, p.ID, `{"oauth":{"refresh_token":"1//own","email":"me@example.com"}}`)
	if _, err := f.r.DB.Exec(`UPDATE pipelines SET connection_id = NULL WHERE id = $1`, p.ID); err != nil {
		t.Fatal(err)
	}
	if got, _ := f.r.GetPipeline(ctx, p.ID); !strings.Contains(string(got.SourceCredentials), `"refresh_token":"1//own"`) {
		t.Fatalf("an embedded token was dropped: %s", got.SourceCredentials)
	}

	// Beside a column, the startup restore leaves it as stored too.
	if _, err := f.r.DB.Exec(`UPDATE pipelines SET connection_id = $2 WHERE id = $1`, p.ID, id1); err != nil {
		t.Fatal(err)
	}
	if _, err := f.r.SyncPipelineConnections(ctx, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	if c := f.storedCredentials(t, p.ID); !strings.Contains(c, `"refresh_token":"1//own"`) {
		t.Fatalf("the restore dropped an embedded token: %s", c)
	}
}

// An archive and an un-archive of a row without the copy, and a move, keep
// its connection: both write back what the column-backed read gave them.
func TestPipelineConnectionColumn_ArchiveAndMoveWithoutCopy(t *testing.T) {
	ctx := context.Background()
	f := newMirrorFixture(t, "pconnarch")
	id := "c-" + f.slug
	f.connection(t, id, "me@example.com")
	p := f.sheetsPipeline(t, "budget", id)
	f.storeRawCredentials(t, p.ID, `{}`)

	if err := f.r.ArchivePipeline(ctx, p.ID, time.Now(), workspace.Precondition{}); err != nil {
		t.Fatal(err)
	}
	archived, err := f.r.GetPipelineIncludingArchived(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	archived.UpdatedAt = time.Now()
	if err := f.r.UnarchivePipeline(ctx, archived); err != nil || archived.ConnectionID != id {
		t.Fatalf("unarchive: %v, connection %q", err, archived.ConnectionID)
	}

	f.storeRawCredentials(t, p.ID, `{}`)
	live, err := f.r.GetPipeline(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	live.Name, live.DisplayName, live.UpdatedAt = "budget-2", "budget-2", time.Now()
	if err := f.r.MovePipeline(ctx, live); err != nil || live.ConnectionID != id {
		t.Fatalf("move: %v, connection %q", err, live.ConnectionID)
	}
	if c := f.storedCredentials(t, p.ID); workspace.CredentialConnectionRef("google_sheets", json.RawMessage(c)) != id {
		t.Errorf("stored credentials after the move: %s", c)
	}
}
