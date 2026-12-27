package postgres

import (
	"context"
	"database/sql"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	pgxv5 "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/google/uuid"

	"github.com/fairtier/workspace-api/workspace"
)

// 000031 down keeps what a cancel recorded as the nearest outcome the older
// release knows (failed, already announced), and up again restores the
// schema. Run in a scratch database: a migration step down would pull the
// shared test database from under the other tests.
func TestMigration000031_DownAndUp(t *testing.T) {
	admin := testDB(t)
	name := "mig31_" + strings.ReplaceAll(uuid.NewString()[:8], "-", "")
	if _, err := admin.Exec(`CREATE DATABASE ` + name); err != nil {
		t.Fatalf("create scratch database: %v", err)
	}
	t.Cleanup(func() { _, _ = admin.Exec(`DROP DATABASE IF EXISTS ` + name + ` WITH (FORCE)`) })
	u, err := url.Parse(os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	db, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if err := Migrate(db); err != nil {
		t.Fatal(err)
	}

	mustExec := func(q string, args ...any) {
		t.Helper()
		if _, err := db.Exec(q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	repo := &Repository{DB: db}
	ctx := context.Background()
	now := time.Now()
	p := &workspace.Pipeline{CustomerSlug: "m31", Name: "orders", SourceType: "rest_api", SourceConfig: []byte(`{}`), SourceCredentials: []byte(`{}`), DatasetName: "raw", Enabled: true, CreatedAt: now, UpdatedAt: now}
	if err := repo.CreatePipeline(ctx, p); err != nil {
		t.Fatal(err)
	}
	trn := &workspace.Transformation{CustomerSlug: "m31", Name: "marts", RepoRef: "main", Enabled: true, CreatedAt: now, UpdatedAt: now}
	if err := repo.CreateTransformation(ctx, trn); err != nil {
		t.Fatal(err)
	}
	step := workspace.NewWorkflowStep(workspace.StepKindPipeline, string(p.ID))
	step.Retries, step.RetryDelaySeconds, step.OnFailure = 2, 60, workspace.OnFailureContinue
	w := &workspace.Workflow{CustomerSlug: "m31", Name: "nightly", Enabled: true, Steps: []workspace.WorkflowStep{step}, CreatedAt: now, UpdatedAt: now}
	if err := repo.CreateWorkflow(ctx, w); err != nil {
		t.Fatal(err)
	}
	pipe, tr, wf, run := string(p.ID), string(trn.ID), string(w.ID), uuid.NewString()
	mustExec(`INSERT INTO workflow_runs (id, workflow_id, status, trigger, completed_at, cancel_requested_at) VALUES ($1, $2, 'cancelled', 'manual', now(), now())`, run, wf)
	mustExec(`INSERT INTO workflow_step_runs (workflow_run_id, position, kind, ref_id, status, attempt) VALUES ($1, 0, 'pipeline', $2, 'cancelled', 2)`, run, pipe)
	mustExec(`INSERT INTO pipeline_runs (pipeline_id, status, completed_at) VALUES ($1, 'cancelled', now())`, pipe)
	mustExec(`INSERT INTO transformation_runs (transformation_id, status, error_message) VALUES ($1, 'cancelled', 'stopped by a person')`, tr)

	m := migrator(t, db)
	// To 30, not one step: later migrations are on top of 000031.
	if err := m.Migrate(30); err != nil {
		t.Fatalf("000031 down: %v", err)
	}
	var status, msg string
	var announced bool
	if err := db.QueryRow(`SELECT status, error_message, failure_announced_at IS NOT NULL FROM workflow_runs WHERE id = $1`, run).Scan(&status, &msg, &announced); err != nil {
		t.Fatal(err)
	}
	if status != "failed" || msg != "cancelled" || !announced {
		t.Fatalf("workflow run after down = %s %q announced=%v, want failed, cancelled, announced", status, msg, announced)
	}
	if err := db.QueryRow(`SELECT status FROM workflow_step_runs WHERE workflow_run_id = $1`, run).Scan(&status); err != nil || status != "failed" {
		t.Fatalf("step run after down = %s, %v; want failed", status, err)
	}
	if err := db.QueryRow(`SELECT status, failure_announced_at IS NOT NULL FROM pipeline_runs WHERE pipeline_id = $1`, pipe).Scan(&status, &announced); err != nil || status != "failed" || !announced {
		t.Fatalf("pipeline run after down = %s announced=%v, %v", status, announced, err)
	}
	if err := db.QueryRow(`SELECT status, error_message FROM transformation_runs WHERE transformation_id = $1`, tr).Scan(&status, &msg); err != nil || status != "failed" || msg != "stopped by a person" {
		t.Fatalf("transformation run after down = %s %q, %v; want its message kept", status, msg, err)
	}
	// The older schema refuses cancelled again, and has no policy columns.
	if _, err := db.Exec(`UPDATE workflow_runs SET status = 'cancelled' WHERE id = $1`, run); err == nil {
		t.Fatal("cancelled accepted after down")
	}
	if _, err := db.Exec(`SELECT retries FROM workflow_steps`); err == nil {
		t.Fatal("workflow_steps.retries survived down")
	}

	if err := m.Up(); err != nil {
		t.Fatalf("000031 up again: %v", err)
	}
	var retries int
	var onFailure string
	if err := db.QueryRow(`SELECT retries, on_failure FROM workflow_steps WHERE workflow_id = $1`, wf).Scan(&retries, &onFailure); err != nil || retries != 0 || onFailure != "stop" {
		t.Fatalf("step policy after up again = %d %s, %v; want the defaults", retries, onFailure, err)
	}
}

func migrator(t *testing.T, db *sql.DB) *migrate.Migrate {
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
	return m
}
