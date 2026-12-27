package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// Workspace as code, step 1, finished: connections and warehouses get
// immutable names (migration 000022), and what the adopt passes kept in
// memory is kept in the database (migration 000023). Gated on
// TEST_DATABASE_URL like the other DB tests.

const connectionWarehouseNamesMigration = 22

// Every connection takes the slug of the name it had, which becomes its
// display name; a collision gets the id's first 8 characters except on the
// oldest; the name is fixed; down gives the display name back as the name.
func TestConnectionWarehouseNamesMigration(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	ctx := context.Background()
	slug := fmt.Sprintf("conn-slugs-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM connections WHERE customer_slug = $1`, slug)
		if err := Migrate(db); err != nil {
			t.Errorf("migrate back up: %v", err)
		}
	})
	migrateTo(t, db, connectionWarehouseNamesMigration-1)

	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i, c := range []struct{ id, typ, name string }{
		{"c-email", "google", "Tom.Doe@example.com"},
		{"c-label", "google", "finance"},
		{"c-none", "google", "!!!"},
		{"c-old", "google", "a.b"},
		{"c-new", "google", "a b"}, // the same slug as a.b, and younger
		// An old-form file's "connection: x-y" meant c-exact: it keeps the
		// slug though c-derived (x.y) is older.
		{"c-derived", "google", "x.y"},
		{"c-exact", "google", "x-y"},
	} {
		if _, err := db.ExecContext(ctx,
			`INSERT INTO connections (id, customer_slug, type, name, credentials, created_at) VALUES ($1, $2, $3, $4, '{}', $5)`,
			c.id, slug, c.typ, c.name, base.Add(time.Duration(i)*time.Hour)); err != nil {
			t.Fatalf("insert %s: %v", c.id, err)
		}
	}
	migrateTo(t, db, connectionWarehouseNamesMigration)

	want := map[string][2]string{ // id → name, display name
		"c-email":   {"tom-doe-example-com", "Tom.Doe@example.com"},
		"c-label":   {"finance", "finance"},
		"c-none":    {"google", "!!!"},
		"c-old":     {"a-b", "a.b"},
		"c-new":     {"a-b-c0new", "a b"},
		"c-derived": {"x-y-c0derive", "x.y"},
		"c-exact":   {"x-y", "x-y"},
	}
	rows, err := db.QueryContext(ctx, `SELECT id, name, display_name FROM connections WHERE customer_slug = $1`, slug)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string][2]string{}
	for rows.Next() {
		var id, name, display string
		if err := rows.Scan(&id, &name, &display); err != nil {
			t.Fatal(err)
		}
		got[id] = [2]string{name, display}
	}
	_ = rows.Close()
	for id, w := range want {
		if got[id] != w {
			t.Errorf("%s: (name, display) = %v, want %v", id, got[id], w)
		}
	}
	if _, err := db.ExecContext(ctx, `UPDATE connections SET name = 'other' WHERE id = 'c-label'`); err == nil {
		t.Error("a connection's name changed")
	}
	var warehouses bool
	if err := db.QueryRowContext(ctx, `SELECT to_regclass('warehouses') IS NOT NULL`).Scan(&warehouses); err != nil || !warehouses {
		t.Fatalf("warehouses table: %v, %v", warehouses, err)
	}

	migrateTo(t, db, connectionWarehouseNamesMigration-1)
	var name string
	if err := db.QueryRowContext(ctx, `SELECT name FROM connections WHERE id = 'c-email'`).Scan(&name); err != nil || name != "Tom.Doe@example.com" {
		t.Fatalf("name after down = %q, %v", name, err)
	}
}

func TestConnectionStore_NameAndDisplayName(t *testing.T) {
	ctx := context.Background()
	f := newMirrorFixture(t, "connstore")
	t.Cleanup(func() { _, _ = f.r.DB.Exec(`DELETE FROM connections WHERE customer_slug = $1`, f.slug) })
	mk := func(id, name, display string) error {
		return f.r.CreateConnection(ctx, &workspace.Connection{
			ID: id, CustomerSlug: f.slug, Type: workspace.ConnectionTypeGoogle, Name: name, DisplayName: display,
			Status: "active", Credentials: json.RawMessage(`{"refresh_token":"1//r"}`),
		})
	}
	if err := mk("c1-"+f.slug, "finance", "Finance team"); err != nil {
		t.Fatal(err)
	}
	if err := mk("c2-"+f.slug, "finance", "Other"); !errors.Is(err, workspace.ErrConnectionAlreadyExists) {
		t.Errorf("a taken name: err = %v", err)
	}
	if err := mk("c3-"+f.slug, "sales", "Finance team"); !errors.Is(err, workspace.ErrConnectionAlreadyExists) {
		t.Errorf("a taken display name: err = %v", err)
	}
	if err := mk("c4-"+f.slug, "Not A Label", "x"); err == nil {
		t.Error("a name that is no label was stored")
	}
	if err := mk("c5-"+f.slug, "sales", "Sales"); err != nil {
		t.Fatal(err)
	}

	c, err := f.r.GetConnectionByName(ctx, f.slug, "finance")
	if err != nil || c.ID != "c1-"+f.slug || c.DisplayName != "Finance team" {
		t.Fatalf("by name = %+v, %v", c, err)
	}
	if _, err := f.r.GetConnectionByName(ctx, f.slug+"-other", "finance"); !errors.Is(err, workspace.ErrConnectionNotFound) {
		t.Errorf("another workspace's connection by name: err = %v", err)
	}
	if _, err := f.r.UpdateConnectionDisplayName(ctx, f.slug, "c1-"+f.slug, "Sales", workspace.Precondition{}); !errors.Is(err, workspace.ErrConnectionAlreadyExists) {
		t.Errorf("rename onto a taken display name: err = %v", err)
	}
	if _, err := f.r.UpdateConnectionDisplayName(ctx, f.slug, "missing", "Whatever", workspace.Precondition{}); !errors.Is(err, workspace.ErrConnectionNotFound) {
		t.Errorf("rename of a missing connection: err = %v", err)
	}
	if _, err := f.r.UpdateConnectionDisplayName(ctx, f.slug, "c1-"+f.slug, "Finance", workspace.Precondition{}); err != nil {
		t.Fatal(err)
	}
	if c, _ := f.r.GetConnection(ctx, f.slug, "c1-"+f.slug); c.DisplayName != "Finance" || c.Name != "finance" {
		t.Errorf("after rename = %+v", c)
	}
}

// A pipeline write that names a connection which a concurrent delete removes
// before the write commits is refused by the foreign key; the store answers
// ErrConnectionGone (FAILED_PRECONDITION on the wire), not an internal error.
func TestPipelineWriteRacesConnectionDelete(t *testing.T) {
	ctx := context.Background()
	f := newMirrorFixture(t, "conngone")
	id := "c-" + f.slug
	f.connection(t, id, "me@example.com")
	p := f.sheetsPipeline(t, "budget", "")

	tx, err := f.r.DB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `DELETE FROM connections WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		p.SourceCredentials = json.RawMessage(`{"oauth":{"connection_id":"` + id + `"}}`)
		p.UpdatedAt = time.Now()
		done <- f.r.UpdatePipeline(ctx, p)
	}()
	select {
	case err := <-done:
		t.Fatalf("the write did not wait for the delete: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; !errors.Is(err, workspace.ErrConnectionGone) {
		t.Fatalf("err = %v, want ErrConnectionGone", err)
	}
}

func TestWarehouseLabels(t *testing.T) {
	ctx := context.Background()
	f := newMirrorFixture(t, "whlabels")
	t.Cleanup(func() { _, _ = f.r.DB.Exec(`DELETE FROM warehouses WHERE customer_slug = $1`, f.slug) })

	id1, id2 := "w1-"+f.slug, "w2-"+f.slug
	if _, err := f.r.SetWarehouseLabel(ctx, f.slug, core.Warehouse{ID: id1, Name: "sales", DisplayName: "Sales"}, workspace.Precondition{}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.r.SetWarehouseLabel(ctx, f.slug, core.Warehouse{ID: id1, Name: "sales", DisplayName: "Sales data"}, workspace.Precondition{}); err != nil {
		t.Fatal(err)
	}
	labels, err := f.r.ListWarehouseLabels(ctx, f.slug)
	if err != nil || len(labels) != 1 || labels[id1].DisplayName != "Sales data" {
		t.Fatalf("labels = %v, %v", labels, err)
	}
	// The same name under another id: the old warehouse is gone from the
	// catalog, and its label with it.
	if _, err := f.r.SetWarehouseLabel(ctx, f.slug, core.Warehouse{ID: id2, Name: "sales", DisplayName: "New sales"}, workspace.Precondition{}); err != nil {
		t.Fatal(err)
	}
	if labels, _ := f.r.ListWarehouseLabels(ctx, f.slug); len(labels) != 1 || labels[id2].DisplayName != "New sales" {
		t.Fatalf("labels after a re-create = %v", labels)
	}
	if labels, _ := f.r.ListWarehouseLabels(ctx, f.slug+"-other"); len(labels) != 0 {
		t.Errorf("another workspace sees %v", labels)
	}
}

// A connection attached by an adopt pass marks the pipeline before the write,
// and the mark outlives a converge that fails and a restart: a fresh sweeper
// (no memory) converges the workspace, which clears it.
func TestRenderPendingSurvivesFailedConvergeAndRestart(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "rpending")
	f.pipes.Connections, f.pipes.Ownership, f.pipes.RenderPending = f.r, f.r, f.r
	t.Cleanup(func() { _, _ = f.r.DB.Exec(`DELETE FROM connections WHERE customer_slug = $1`, f.slug) })

	// Imported naming a connection the workspace does not have yet.
	f.git.repo("pipelines")["pipelines/budget.yaml"] = "display_name: Budget\ndlt_name: pipeline_budget\nconnection: finance\n" +
		"source_type: google_sheets\nsource_config:\n  range_names: ['Sheet1!A1:D']\n" +
		"  spreadsheet_url_or_id: 1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms\ndataset_name: raw_budget\nenabled: true\n"
	f.sweep(t)
	p, err := f.r.GetPipelineByName(ctx, f.slug, "budget")
	if err != nil || p.UnresolvedConnection != "finance" {
		t.Fatalf("imported = %+v, %v; want needs connection finance", p, err)
	}

	if err := f.r.CreateConnection(ctx, &workspace.Connection{
		ID: "c-" + f.slug, CustomerSlug: f.slug, Type: workspace.ConnectionTypeGoogle, Name: "finance", DisplayName: "Finance team",
		Status: "active", Credentials: json.RawMessage(`{"refresh_token":"1//r","email":"finance@example.com"}`),
	}); err != nil {
		t.Fatal(err)
	}
	f.git.failPuts = errors.New("gitea refuses commits")
	f.sweep(t) // attaches, then its converge fails
	if got, _ := f.r.GetPipeline(ctx, p.ID); got.ConnectionID != "c-"+f.slug {
		t.Fatalf("not attached: %+v", got)
	}
	if pending, err := f.r.PipelineCredentialsRenderPending(ctx, f.slug); err != nil || !pending {
		t.Fatalf("after a failed converge: pending = %v, %v; want marked", pending, err)
	}

	f.git.failPuts = nil
	f.sweep(t) // a fresh sweeper: what a restart keeps is the database
	if pending, err := f.r.PipelineCredentialsRenderPending(ctx, f.slug); err != nil || pending {
		t.Fatalf("after the converge: pending = %v, %v; want cleared", pending, err)
	}
	if c := f.git.repo("pipelines")["pipelines/budget.yaml"]; !strings.Contains(c, "\nconnection: finance\n") {
		t.Errorf("rendered file:\n%s", c)
	}
}

// An imported file names its connection: it is attached and the credential
// file rendered, by the same sweep or, when that render fails, the next. A
// line in the form before connection names (the display name) is refused
// since step 8, and the pipeline keeps its connection.
func TestPipelineFileImportAttachesItsConnection(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "conndisplay")
	f.pipes.Connections, f.pipes.Ownership, f.pipes.RenderPending = f.r, f.r, f.r
	t.Cleanup(func() { _, _ = f.r.DB.Exec(`DELETE FROM connections WHERE customer_slug = $1`, f.slug) })
	if err := f.r.CreateConnection(ctx, &workspace.Connection{
		ID: "c-" + f.slug, CustomerSlug: f.slug, Type: workspace.ConnectionTypeGoogle, Name: "finance", DisplayName: "finance@example.com",
		Status: "active", Credentials: json.RawMessage(`{"refresh_token":"1//r","email":"finance@example.com"}`),
	}); err != nil {
		t.Fatal(err)
	}
	f.git.repo("pipelines")["pipelines/budget.yaml"] = "display_name: Budget\ndlt_name: pipeline_budget\nconnection: finance\n" +
		"source_type: google_sheets\nsource_config:\n  range_names: ['Sheet1!A1:D']\n" +
		"  spreadsheet_url_or_id: 1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms\ndataset_name: raw_budget\nenabled: true\n"
	// The import attaches the connection, so the box's credential file is
	// this service's to render: marked, and rendered by the same sweep. A
	// render that fails keeps the mark for the next one.
	f.git.failPuts = errors.New("gitea refuses commits")
	f.sweep(t)
	p, err := f.r.GetPipelineByName(ctx, f.slug, "budget")
	if err != nil || p.ConnectionID != "c-"+f.slug || p.UnresolvedConnection != "" {
		t.Fatalf("imported = %+v, %v; want the connection attached", p, err)
	}
	if pending, _ := f.r.PipelineCredentialsRenderPending(ctx, f.slug); !pending {
		t.Fatal("an import that attached a connection left no render mark")
	}
	f.git.failPuts = nil
	f.sweep(t)
	if pending, _ := f.r.PipelineCredentialsRenderPending(ctx, f.slug); pending {
		t.Error("the render mark outlived the render")
	}
	if c := f.git.repo("pipelines")["pipelines/budget.yaml"]; !strings.Contains(c, "\nconnection: finance\n") {
		t.Errorf("rendered file:\n%s", c)
	}
	// An edit that names it by display name is refused.
	f.edit(t, "pipelines", "pipelines/budget.yaml", "connection: finance\n", "connection: finance@example.com\n")
	f.sweep(t)
	if n := f.notes.titled("Pipeline file edit could not be applied"); n != 1 {
		t.Errorf("the display-name form was not refused: %+v", f.notes.notes)
	}
	if got, _ := f.r.GetPipeline(ctx, p.ID); got.ConnectionID != "c-"+f.slug {
		t.Errorf("connection after the edit = %q", got.ConnectionID)
	}
}

// A move whose old transformation is kept (still in use) waits for its
// display name in the database: a restart in between loses nothing, and the
// file keeps saying it meanwhile.
func TestHeldDisplayNameSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "heldname")
	marts := f.transformation(t, "marts", "")
	marts.DisplayName, marts.UpdatedAt = "Marts", time.Now()
	if err := f.r.UpdateTransformation(ctx, marts); err != nil {
		t.Fatal(err)
	}
	f.workflow(t, "nightly", workspace.NewWorkflowStep(workspace.StepKindTransformation, string(marts.ID)))
	f.render(t)

	repo := f.git.repo("transformations")
	repo["transformations/marts-v2.yaml"] = repo["transformations/marts.yaml"]
	delete(repo, "transformations/marts.yaml")
	f.sweep(t)
	moved, err := f.r.GetTransformationByName(ctx, f.slug, "marts-v2")
	if err != nil || moved.DisplayName != "marts-v2" {
		t.Fatalf("moved = %+v, %v; want it showing its name while Marts is held", moved, err)
	}
	if rows, _ := f.r.GetTransformationDefinitionRenders(ctx, f.slug); rows[moved.ID].PendingDisplayName != "Marts" {
		t.Fatalf("pending = %q, want Marts", rows[moved.ID].PendingDisplayName)
	}

	f.restart()
	if !strings.Contains(repo["transformations/marts-v2.yaml"], "display_name: Marts\n") {
		t.Errorf("the moved file no longer asks for Marts:\n%s", repo["transformations/marts-v2.yaml"])
	}
	repo["workflows/nightly.yaml"] = strings.Replace(repo["workflows/nightly.yaml"], "transformation: marts\n", "transformation: marts-v2\n", 1)
	f.sweep(t)
	if got, _ := f.r.GetTransformationByName(ctx, f.slug, "marts-v2"); got.DisplayName != "Marts" {
		t.Errorf("after a restart: display name = %q, want Marts", got.DisplayName)
	}
	if n := f.notes.titled("Transformation display name already taken"); n != 0 {
		t.Errorf("a held move was reported as a taken name %d times", n)
	}
}

// A copy of a file whose display name a resource with its file in the repo
// keeps: reported once, the wait ends, and the copy's file says its name.
func TestTakenDisplayNameReportedOnce(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "takenname")
	marts := f.transformation(t, "marts", "")
	marts.DisplayName, marts.UpdatedAt = "Marts", time.Now()
	if err := f.r.UpdateTransformation(ctx, marts); err != nil {
		t.Fatal(err)
	}
	f.render(t)
	repo := f.git.repo("transformations")
	repo["transformations/marts-copy.yaml"] = repo["transformations/marts.yaml"]
	f.sweep(t)
	f.sweep(t)
	f.sweep(t)
	if n := f.notes.titled("Transformation display name already taken"); n != 1 {
		t.Errorf("reported %d times, want once", n)
	}
	cp, err := f.r.GetTransformationByName(ctx, f.slug, "marts-copy")
	if err != nil || cp.DisplayName != "marts-copy" {
		t.Fatalf("copy = %+v, %v", cp, err)
	}
	if rows, _ := f.r.GetTransformationDefinitionRenders(ctx, f.slug); rows[cp.ID].PendingDisplayName != "" {
		t.Errorf("still waiting for %q", rows[cp.ID].PendingDisplayName)
	}
	if err := f.trans.SyncCustomer(ctx, f.slug, nil); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(repo["transformations/marts-copy.yaml"], "display_name: marts-copy\n") {
		t.Errorf("copy's file:\n%s", repo["transformations/marts-copy.yaml"])
	}
}

// restart replaces the mirrors with fresh ones over the same database and
// repos: what a pod restart keeps and loses.
func (f *boxFixture) restart() {
	p, tr, w := f.pipes, f.trans, f.flows
	f.pipes = &workspace.PipelineMirror{
		Workspaces: p.Workspaces, Credentials: p.Credentials, Pipelines: p.Pipelines,
		DefinitionRenders: p.DefinitionRenders, Notifications: p.Notifications, Ownership: p.Ownership,
		Importer: p.Importer, Schemas: p.Schemas, Connections: p.Connections, RenderPending: p.RenderPending,
		NewClient: p.NewClient, Logger: p.Logger,
	}
	f.trans = &workspace.TransformationMirror{
		Workspaces: tr.Workspaces, Credentials: tr.Credentials, Transformations: tr.Transformations,
		Pipelines: tr.Pipelines, DefinitionRenders: tr.DefinitionRenders, Notifications: tr.Notifications,
		Importer: tr.Importer, Schemas: tr.Schemas, WorkflowRenders: tr.WorkflowRenders,
		NewClient: tr.NewClient, Logger: tr.Logger,
	}
	f.flows = &workspace.WorkflowMirror{
		Workspaces: w.Workspaces, Credentials: w.Credentials, Workflows: w.Workflows,
		Pipelines: w.Pipelines, Transformations: w.Transformations, DefinitionRenders: w.DefinitionRenders,
		Importer: w.Importer, Notifications: w.Notifications, Schemas: w.Schemas,
		TransformationRenders: w.TransformationRenders, NewClient: w.NewClient, Logger: w.Logger,
	}
}

// A display name waiting since before 0.87.0, from a file's padded
// display_name, is not applied when the sweep gets to it: the
// transformation keeps its name and stops waiting.
func TestPaddedPendingDisplayNameIsDropped(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "paddedpend")
	tr := f.transformation(t, "marts-v2", "")
	f.render(t)
	if err := f.r.SetTransformationPendingDisplayName(ctx, tr.ID, "Marts "); err != nil {
		t.Fatal(err)
	}
	f.sweep(t)
	if got, _ := f.r.GetTransformation(ctx, tr.ID); got.DisplayName != "marts-v2" {
		t.Errorf("display name = %q, want the name kept", got.DisplayName)
	}
	if rows, _ := f.r.GetTransformationDefinitionRenders(ctx, f.slug); rows[tr.ID].PendingDisplayName != "" {
		t.Errorf("still waiting for %q", rows[tr.ID].PendingDisplayName)
	}
}
