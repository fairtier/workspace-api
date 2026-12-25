package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// Gated on TEST_DATABASE_URL like the other DB tests.

const connectionNamesMigration = 20

// Migration 000020: a connection's name is unique per workspace, not per
// (workspace, type), because a pipeline file names its connection by it. A
// name two types share is kept by the oldest connection; every later one is
// renamed "<name> (<type> <id>)", deterministically, and its id (what
// pipelines reference) does not change. Down restores the per-type key and
// keeps the new names.
func TestConnectionNamesMigration(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	ctx := context.Background()
	slug := fmt.Sprintf("conn-names-%d", time.Now().UnixNano())
	other := slug + "-other"
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM connections WHERE customer_slug IN ($1, $2)`, slug, other)
		_, _ = db.Exec(`DELETE FROM pipelines WHERE customer_slug = $1`, slug)
		if err := Migrate(db); err != nil {
			t.Errorf("migrate back up: %v", err)
		}
	})
	migrateTo(t, db, connectionNamesMigration-1)

	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	insert := func(id, customer, typ, name string, age int) {
		t.Helper()
		if _, err := db.ExecContext(ctx,
			`INSERT INTO connections (id, customer_slug, type, name, credentials, created_at) VALUES ($1, $2, $3, $4, '{}', $5)`,
			id, customer, typ, name, base.Add(time.Duration(age)*time.Hour)); err != nil {
			t.Fatalf("insert %s: %v", id, err)
		}
	}
	insert("c-old", slug, "google", "shared", 0)
	insert("c-new", slug, "postgres", "shared", 2)
	insert("c-mid", slug, "s3", "shared", 1)
	insert("c-solo", slug, "google", "solo", 0)
	insert("c-elsewhere", other, "postgres", "shared", 0) // another workspace

	migrateTo(t, db, connectionNamesMigration)

	names := map[string]string{}
	rows, err := db.QueryContext(ctx, `SELECT id, name FROM connections WHERE customer_slug IN ($1, $2)`, slug, other)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id, name string
		if err := rows.Scan(&id, &name); err != nil {
			t.Fatal(err)
		}
		names[id] = name
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"c-old":       "shared",
		"c-mid":       "shared (s3 c-mid)",
		"c-new":       "shared (postgres c-new)",
		"c-solo":      "solo",
		"c-elsewhere": "shared",
	}
	for id, w := range want {
		if names[id] != w {
			t.Errorf("%s: name = %q, want %q", id, names[id], w)
		}
	}

	// The store writes the current schema (000022 split the name).
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	r := &Repository{DB: db}
	dup := &workspace.Connection{ID: "c-dup", CustomerSlug: slug, Type: "postgres", Name: "solo-2", DisplayName: "solo", Status: "active", Credentials: json.RawMessage(`{}`)}
	if err := r.CreateConnection(ctx, dup); !errors.Is(err, workspace.ErrConnectionAlreadyExists) {
		t.Fatalf("a name another type has: err = %v, want ErrConnectionAlreadyExists", err)
	}

	// Rolling back: the per-type key again, the new names kept.
	migrateTo(t, db, connectionNamesMigration-1)
	var n int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM connections WHERE customer_slug = $1 AND name LIKE 'shared (%'`, slug).Scan(&n); err != nil || n != 2 {
		t.Fatalf("renamed after down: %d, %v", n, err)
	}
	insert("c-dup", slug, "postgres", "solo", 3)
	var hasColumn bool
	if err := db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'pipelines' AND column_name = 'unresolved_connection')`).Scan(&hasColumn); err != nil || hasColumn {
		t.Fatalf("unresolved_connection after down: %v, %v", hasColumn, err)
	}
}

// The connection a pipeline's file names that the workspace does not have is
// written by the import and by its setter only: a save leaves it alone.
func TestPipelineUnresolvedConnection(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	r := &Repository{DB: db}
	ctx := context.Background()
	slug := fmt.Sprintf("unresolved-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM pipelines WHERE customer_slug = $1`, slug)
	})

	now := time.Now()
	p := &workspace.Pipeline{
		CustomerSlug: slug, Name: "budget", DisplayName: "Budget", SourceType: "google_sheets",
		SourceConfig: []byte(`{}`), DatasetName: "raw_budget", Enabled: true, CreatedAt: now, UpdatedAt: now,
		CredentialsExternal: true, UnresolvedConnection: "me@example.com",
	}
	if err := r.ImportPipeline(ctx, p); err != nil {
		t.Fatal(err)
	}
	check := func(t *testing.T, want string) {
		t.Helper()
		got, err := r.GetPipeline(ctx, p.ID)
		if err != nil {
			t.Fatal(err)
		}
		listed, err := r.ListPipelinesByCustomer(ctx, slug)
		if err != nil || len(listed) != 1 {
			t.Fatalf("list = %+v, %v", listed, err)
		}
		if got.UnresolvedConnection != want || listed[0].UnresolvedConnection != want {
			t.Fatalf("unresolved = %q (get), %q (list), want %q", got.UnresolvedConnection, listed[0].UnresolvedConnection, want)
		}
	}
	check(t, "me@example.com")

	p.Schedule = "0 6 * * *"
	p.UnresolvedConnection = ""
	p.UpdatedAt = time.Now()
	if err := r.UpdatePipeline(ctx, p); err != nil {
		t.Fatal(err)
	}
	check(t, "me@example.com")

	if err := r.SetPipelineUnresolvedConnection(ctx, p.ID, ""); err != nil {
		t.Fatal(err)
	}
	check(t, "")
	if err := r.SetPipelineUnresolvedConnection(ctx, "00000000-0000-4000-8000-00000000dead", "x"); !errors.Is(err, workspace.ErrPipelineNotFound) {
		t.Fatalf("unknown pipeline: err = %v", err)
	}
}
