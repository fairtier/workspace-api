package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	pgxv5 "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	"github.com/golang-migrate/migrate/v4/source/iofs"

	"github.com/fairtier/workspace-api/workspace"
)

// Gated on TEST_DATABASE_URL like the other DB tests.

func migrateTo(t *testing.T, db *sql.DB, version uint) {
	t.Helper()
	source, err := iofs.New(migrations, "migrations")
	if err != nil {
		t.Fatal(err)
	}
	driver, err := pgxv5.WithInstance(db, &pgxv5.Config{})
	if err != nil {
		t.Fatal(err)
	}
	m, err := migrate.NewWithInstance("iofs", source, "pgx5", driver)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Migrate(version); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		t.Fatalf("migrate to %d: %v", version, err)
	}
}

// The names the pipelines had before migration 000013: each keeps the one it
// ran under, and one dlt never accepted gets its id's. The SQL rule must agree
// with workspace.ValidDltPipelineName, which the import uses for the same
// decision.
func TestPipelineDltNameMigration(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	slug := fmt.Sprintf("dltname-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM pipelines WHERE customer_slug = $1`, slug)
		if err := Migrate(db); err != nil {
			t.Errorf("migrate back up: %v", err)
		}
	})
	migrateTo(t, db, 12)

	names := []string{
		"Basic Auth test", "google-sheet-test", "incremental-posts", "jsonplaceholder-posts",
		"My File", "NYC Taxi Trips", "Taxi Zones", "test", "merge-check",
		"merge-0.27-check", "50%", "a{b}", "a/b", `a"b`, "a:b", "a\tb", "a\x7fb",
		" lead", "trail ", "con", "CLOCK$", "lpt²", "NUL1", "COM10", "ä日本#'&+=@!$()[]~^`",
	}
	ids := map[string]string{}
	for _, name := range names {
		var id string
		if err := db.QueryRow(
			`INSERT INTO pipelines (customer_slug, name, source_type, dataset_name) VALUES ($1, $2, 'rest_api', 'ds') RETURNING id`,
			slug, name,
		).Scan(&id); err != nil {
			t.Fatalf("insert %q: %v", name, err)
		}
		ids[name] = id
	}

	migrateTo(t, db, 13)

	for _, name := range names {
		var got string
		if err := db.QueryRow(`SELECT dlt_name FROM pipelines WHERE id = $1`, ids[name]).Scan(&got); err != nil {
			t.Fatal(err)
		}
		want := name
		if !workspace.ValidDltPipelineName(name) {
			want = workspace.IDDltName(workspace.PipelineID(ids[name]))
		}
		if got != want {
			t.Errorf("%q: dlt_name = %q, want %q", name, got, want)
		}
	}
}

func TestPipelineDltNameIsFixedAtCreation(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	r := &Repository{DB: db}
	ctx := context.Background()
	slug := fmt.Sprintf("dltname-%d", time.Now().UnixNano())
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM pipelines WHERE customer_slug = $1`, slug) })

	// The Console accepts this name; dlt refuses it as a pipeline name (PV1100).
	p := &workspace.Pipeline{
		CustomerSlug: slug, Name: "merge-0-27-check", DisplayName: "merge-0.27-check", SourceType: "rest_api", DatasetName: "ds", SourceConfig: json.RawMessage(`{}`),
		WriteDisposition: "merge", Enabled: true, CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := r.CreatePipeline(ctx, p); err != nil {
		t.Fatal(err)
	}
	want := workspace.IDDltName(p.ID)
	if p.DltName != want {
		t.Fatalf("created dlt_name = %q, want %q", p.DltName, want)
	}

	p.DisplayName = "renamed"
	if err := r.UpdatePipeline(ctx, p); err != nil {
		t.Fatal(err)
	}
	got, err := r.GetPipeline(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.DisplayName != "renamed" || got.DltName != want {
		t.Fatalf("after a rename: display name %q, dlt_name %q; want renamed, %q", got.DisplayName, got.DltName, want)
	}
	list, err := r.ListPipelinesByCustomer(ctx, slug)
	if err != nil || len(list) != 1 || list[0].DltName != want {
		t.Fatalf("list = %+v, %v; want the dlt name", list, err)
	}

	// A re-created row (delete compensation) and an import keep theirs.
	kept := &workspace.Pipeline{
		CustomerSlug: slug, Name: "again", DltName: "kept", SourceType: "rest_api", DatasetName: "ds2", SourceConfig: json.RawMessage(`{}`),
		Enabled: true, CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := r.CreatePipeline(ctx, kept); err != nil || kept.DltName != "kept" {
		t.Fatalf("create with a dlt name: %v, %q", err, kept.DltName)
	}
	dup := &workspace.Pipeline{
		ID: "3f2b8c1e-0a4d-4b1e-9d3a-2c5e7f9a1b3d", CustomerSlug: slug, Name: "dup", DltName: "kept",
		SourceType: "rest_api", DatasetName: "ds3", SourceConfig: json.RawMessage(`{}`), Enabled: true, CreatedAt: time.Now(), UpdatedAt: time.Now(),
	}
	if err := r.ImportPipeline(ctx, dup); !errors.Is(err, workspace.ErrPipelineAlreadyExists) {
		t.Fatalf("import of a second pipeline under one dlt name: %v, want ErrPipelineAlreadyExists", err)
	}
}
