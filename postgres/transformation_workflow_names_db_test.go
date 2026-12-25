package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// Gated on TEST_DATABASE_URL like the other DB tests.

// resourceNamesMigration names transformations and workflows.
const resourceNamesMigration = 18

// resourceNameCase is one row before the migration: its display name, the
// path its file is rendered at ("" for none) and the name it must get.
type resourceNameCase struct {
	display, path, want string
}

// Migration 000018: every transformation and workflow takes the stem of the
// path its file is rendered at as its name, so no file moves, and its old
// name becomes its display name. The first three transformations have the
// shapes the demo workspace's have (a label already, a label display name, a
// display name with spaces and capitals); the rest are the cases a stem or a
// name can be.
func TestTransformationWorkflowNamesMigration(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	slug := fmt.Sprintf("tw-names-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM workflows WHERE customer_slug = $1`, slug)
		_, _ = db.Exec(`DELETE FROM transformations WHERE customer_slug = $1`, slug)
		if err := Migrate(db); err != nil {
			t.Errorf("migrate back up: %v", err)
		}
	})
	migrateTo(t, db, resourceNamesMigration-1)

	long := strings.Repeat("abcdefghij", 7) // 70
	transformations := []resourceNameCase{
		{"starter-validation", "transformations/starter-validation.yaml", "starter-validation"},
		{"models", "transformations/models.yaml", "models"},
		{"NYC Taxi Pulse", "transformations/nyc-taxi-pulse.yaml", "nyc-taxi-pulse"},
		// A collision the renderer suffixed keeps its path.
		{"Sync", "transformations/sync-11111111.yaml", "sync-11111111"},
		// A hand-imported path that is no label is slugged.
		{"Hand made", "transformations/Hand_Made.yaml", "hand-made"},
		// A stem longer than a label is cut to 63, without a trailing dash.
		{"Long", "transformations/" + long + ".yaml", long[:63]},
		{"Long dash", "transformations/" + strings.Repeat("a", 62) + "-bcd.yaml", strings.Repeat("a", 62)},
		// No render row: the slug the renderer gave its display name.
		{"Orders EU", "", "orders-eu"},
		{"Účty", "", "ty"},
	}
	workflows := []resourceNameCase{
		{"Nightly", "workflows/nightly.yaml", "nightly"},
		{"Hand made", "workflows/Hand_Made.yaml", "hand-made"},
		{"Long", "workflows/" + long + ".yaml", long[:63]},
		{"Morning run", "", "morning-run"},
	}
	insertT := func(display string) string {
		t.Helper()
		var id string
		if err := db.QueryRow(`INSERT INTO transformations (customer_slug, name) VALUES ($1, $2) RETURNING id`, slug, display).Scan(&id); err != nil {
			t.Fatalf("insert transformation %q: %v", display, err)
		}
		return id
	}
	insertW := func(display string) string {
		t.Helper()
		var id string
		if err := db.QueryRow(`INSERT INTO workflows (customer_slug, name) VALUES ($1, $2) RETURNING id`, slug, display).Scan(&id); err != nil {
			t.Fatalf("insert workflow %q: %v", display, err)
		}
		return id
	}
	renderT := func(id, path string) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO transformation_definition_renders (transformation_id, path, blob_sha) VALUES ($1, $2, 'sha')`, id, path); err != nil {
			t.Fatal(err)
		}
	}
	renderW := func(id, path string) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO workflow_definition_renders (workflow_id, path, blob_sha) VALUES ($1, $2, 'sha')`, id, path); err != nil {
			t.Fatal(err)
		}
	}
	tIDs, wIDs := map[string]string{}, map[string]string{}
	for _, c := range transformations {
		tIDs[c.display] = insertT(c.display)
		if c.path != "" {
			renderT(tIDs[c.display], c.path)
		}
	}
	for _, c := range workflows {
		wIDs[c.display] = insertW(c.display)
		if c.path != "" {
			renderW(wIDs[c.display], c.path)
		}
	}
	// Nothing usable and no render row: the id's first 8.
	noName := insertT("日本")
	// Two rows wanting one name: the one whose file is at it keeps it.
	atPath := insertT("Orders")
	renderT(atPath, "transformations/orders.yaml")
	unrendered := insertT("orders!")
	wAtPath := insertW("Daily")
	renderW(wAtPath, "workflows/daily.yaml")
	wUnrendered := insertW("daily!")

	migrateTo(t, db, resourceNamesMigration)

	nameOf := func(table, id string) (name, display string) {
		t.Helper()
		if err := db.QueryRow(`SELECT name, display_name FROM `+table+` WHERE id = $1`, id).Scan(&name, &display); err != nil {
			t.Fatal(err)
		}
		return name, display
	}
	check := func(table string, cases []resourceNameCase, ids map[string]string) {
		t.Helper()
		for _, c := range cases {
			name, display := nameOf(table, ids[c.display])
			if name != c.want || display != c.display {
				t.Errorf("%s %q (%s): name, display = %q, %q, want %q, %q", table, c.display, c.path, name, display, c.want, c.display)
			}
			if !workspace.ValidResourceName(name) {
				t.Errorf("%s %q: %q is not a valid name", table, c.display, name)
			}
		}
	}
	check("transformations", transformations, tIDs)
	check("workflows", workflows, wIDs)
	if name, _ := nameOf("transformations", noName); name != noName[:8] {
		t.Errorf("no usable characters: name = %q, want %q", name, noName[:8])
	}
	if name, _ := nameOf("transformations", atPath); name != "orders" {
		t.Errorf("the row at transformations/orders.yaml: name = %q", name)
	}
	if name, _ := nameOf("transformations", unrendered); name != "orders-"+unrendered[:8] {
		t.Errorf("the other: name = %q, want orders-%s", name, unrendered[:8])
	}
	if name, _ := nameOf("workflows", wAtPath); name != "daily" {
		t.Errorf("the row at workflows/daily.yaml: name = %q", name)
	}
	if name, _ := nameOf("workflows", wUnrendered); name != "daily-"+wUnrendered[:8] {
		t.Errorf("the other workflow: name = %q, want daily-%s", name, wUnrendered[:8])
	}

	// Fixed at create, and always a label.
	for table, id := range map[string]string{"transformations": atPath, "workflows": wAtPath} {
		if _, err := db.Exec(`UPDATE `+table+` SET name = 'renamed' WHERE id = $1`, id); err == nil {
			t.Errorf("%s: a name change was accepted", table)
		}
		if _, err := db.Exec(`UPDATE `+table+` SET display_name = 'Renamed (EU)' WHERE id = $1`, id); err != nil {
			t.Errorf("%s: a display rename was refused: %v", table, err)
		}
		if _, err := db.Exec(`INSERT INTO `+table+` (customer_slug, name, display_name) VALUES ($1, 'Not_A_Label', 'x')`, slug); err == nil {
			t.Errorf("%s: a name that is no label was accepted", table)
		}
	}

	// Down: the display name is the name again.
	migrateTo(t, db, resourceNamesMigration-1)
	var back string
	if err := db.QueryRow(`SELECT name FROM transformations WHERE id = $1`, tIDs["NYC Taxi Pulse"]).Scan(&back); err != nil || back != "NYC Taxi Pulse" {
		t.Errorf("after down: transformation name = %q, %v", back, err)
	}
	if err := db.QueryRow(`SELECT name FROM workflows WHERE id = $1`, wIDs["Nightly"]).Scan(&back); err != nil || back != "Nightly" {
		t.Errorf("after down: workflow name = %q, %v", back, err)
	}
	if err := db.QueryRow(`SELECT name FROM workflows WHERE id = $1`, wAtPath).Scan(&back); err != nil || back != "Renamed (EU)" {
		t.Errorf("after down: a display rename is the name: %q, %v", back, err)
	}
}

func TestTransformationNames(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	ctx := context.Background()
	slug := fmt.Sprintf("t-byname-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM transformations WHERE customer_slug = $1`, slug)
		_, _ = db.Exec(`DELETE FROM pipelines WHERE customer_slug = $1`, slug)
	})
	r := &Repository{DB: db}

	trigger := &workspace.Pipeline{CustomerSlug: slug, Name: "orders", DisplayName: "Orders", SourceType: "rest_api", SourceConfig: []byte(`{}`), DatasetName: "raw_orders", CreatedAt: time.Now(), UpdatedAt: time.Now()}
	if err := r.CreatePipeline(ctx, trigger); err != nil {
		t.Fatal(err)
	}
	create := func(t *testing.T, name, display string) *workspace.Transformation {
		t.Helper()
		tr := &workspace.Transformation{CustomerSlug: slug, Name: name, DisplayName: display, RepoRef: "main", TriggerAfterPipelineID: trigger.ID, Enabled: true, CreatedAt: time.Now(), UpdatedAt: time.Now()}
		if err := r.CreateTransformation(ctx, tr); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		return tr
	}

	t.Run("get by name, update keeps it, trigger served by name", func(t *testing.T) {
		tr := create(t, "marts", "Marts")
		got, err := r.GetTransformationByName(ctx, slug, "marts")
		if err != nil || got.ID != tr.ID || got.DisplayName != "Marts" || got.TriggerAfterPipelineName != "orders" {
			t.Fatalf("got %+v, %v", got, err)
		}
		if _, err := r.GetTransformationByName(ctx, "someone-else", "marts"); !errors.Is(err, workspace.ErrTransformationNotFound) {
			t.Fatalf("another workspace: err = %v", err)
		}
		list, err := r.ListTransformationsByCustomer(ctx, slug)
		if err != nil || len(list) != 1 || list[0].Name != "marts" || list[0].DisplayName != "Marts" || list[0].TriggerAfterPipelineName != "orders" {
			t.Fatalf("list = %+v, %v", list, err)
		}
		got.DisplayName = "Marts (EU)"
		got.Name = "ignored"
		if err := r.UpdateTransformation(ctx, got); err != nil {
			t.Fatal(err)
		}
		again, err := r.GetTransformation(ctx, tr.ID)
		if err != nil || again.Name != "marts" || again.DisplayName != "Marts (EU)" {
			t.Fatalf("after update: %+v, %v", again, err)
		}
		if err := r.CreateTransformation(ctx, &workspace.Transformation{CustomerSlug: slug, Name: "marts", DisplayName: "Other", RepoRef: "main"}); !errors.Is(err, workspace.ErrTransformationAlreadyExists) {
			t.Fatalf("a second marts: err = %v", err)
		}
		if err := r.DeleteTransformation(ctx, tr.ID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
	})

	// marts deleted, marts created again: a new transformation, a new uid,
	// no run history.
	t.Run("delete marts, recreate marts, starts fresh", func(t *testing.T) {
		old := create(t, "marts", "Marts")
		if err := r.CreateTransformationRun(ctx, &workspace.TransformationRun{TransformationID: old.ID, Status: "success"}); err != nil {
			t.Fatal(err)
		}
		if err := r.DeleteTransformation(ctx, old.ID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		fresh := create(t, "marts", "Marts")
		if fresh.ID == old.ID {
			t.Fatalf("recreated under the old id %s", old.ID)
		}
		runs, err := r.ListRecentTransformationRuns(ctx, fresh.ID, 10)
		if err != nil || len(runs) != 0 {
			t.Fatalf("runs = %+v, %v", runs, err)
		}
		if err := r.DeleteTransformation(ctx, fresh.ID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("import without an id mints one", func(t *testing.T) {
		tr := &workspace.Transformation{CustomerSlug: slug, Name: "from-git", DisplayName: "From git", RepoRef: "main", Enabled: true, CreatedAt: time.Now(), UpdatedAt: time.Now()}
		if err := r.ImportTransformation(ctx, tr); err != nil {
			t.Fatal(err)
		}
		got, err := r.GetTransformationByName(ctx, slug, "from-git")
		if err != nil || tr.ID == "" || got.ID != tr.ID {
			t.Fatalf("got %+v, %v (imported id %q)", got, err, tr.ID)
		}
	})
}

func TestWorkflowNames(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	ctx := context.Background()
	slug := fmt.Sprintf("w-byname-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM workflows WHERE customer_slug = $1`, slug)
		_, _ = db.Exec(`DELETE FROM transformations WHERE customer_slug = $1`, slug)
	})
	r := &Repository{DB: db}

	target := &workspace.Transformation{CustomerSlug: slug, Name: "marts", DisplayName: "Marts", RepoRef: "main", Enabled: true}
	if err := r.CreateTransformation(ctx, target); err != nil {
		t.Fatal(err)
	}
	create := func(t *testing.T, name, display string) *workspace.Workflow {
		t.Helper()
		w := &workspace.Workflow{
			CustomerSlug: slug, Name: name, DisplayName: display, Enabled: true, CreatedAt: time.Now(), UpdatedAt: time.Now(),
			Steps: []workspace.WorkflowStep{workspace.NewWorkflowStep(workspace.StepKindTransformation, string(target.ID))},
		}
		if err := r.CreateWorkflow(ctx, w); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		return w
	}

	t.Run("get by name, update keeps it, steps carry the target's name", func(t *testing.T) {
		w := create(t, "nightly", "Nightly")
		got, err := r.GetWorkflowByName(ctx, slug, "nightly")
		if err != nil || got.ID != w.ID || got.DisplayName != "Nightly" {
			t.Fatalf("got %+v, %v", got, err)
		}
		if len(got.Steps) != 1 || got.Steps[0].RefName != "marts" || got.Steps[0].Name != "Marts" {
			t.Fatalf("steps = %+v", got.Steps)
		}
		if _, err := r.GetWorkflowByName(ctx, "someone-else", "nightly"); !errors.Is(err, workspace.ErrWorkflowNotFound) {
			t.Fatalf("another workspace: err = %v", err)
		}
		got.DisplayName = "Nightly (EU)"
		got.Name = "ignored"
		if err := r.UpdateWorkflow(ctx, got); err != nil {
			t.Fatal(err)
		}
		again, err := r.GetWorkflow(ctx, w.ID)
		if err != nil || again.Name != "nightly" || again.DisplayName != "Nightly (EU)" {
			t.Fatalf("after update: %+v, %v", again, err)
		}
		list, err := r.ListWorkflowsByCustomer(ctx, slug)
		if err != nil || len(list) != 1 || list[0].Name != "nightly" || list[0].DisplayName != "Nightly (EU)" {
			t.Fatalf("list = %+v, %v", list, err)
		}
		if err := r.CreateWorkflow(ctx, &workspace.Workflow{CustomerSlug: slug, Name: "nightly", DisplayName: "Other"}); !errors.Is(err, workspace.ErrWorkflowAlreadyExists) {
			t.Fatalf("a second nightly: err = %v", err)
		}
		if err := r.DeleteWorkflow(ctx, w.ID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("delete nightly, recreate nightly, starts fresh", func(t *testing.T) {
		old := create(t, "nightly", "Nightly")
		run := &workspace.WorkflowRun{WorkflowID: old.ID, Status: workspace.RunStatusPending, Trigger: workspace.WorkflowTriggerManual}
		if err := r.CreateWorkflowRun(ctx, run); err != nil {
			t.Fatal(err)
		}
		if err := r.DeleteWorkflow(ctx, old.ID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		fresh := create(t, "nightly", "Nightly")
		if fresh.ID == old.ID {
			t.Fatalf("recreated under the old id %s", old.ID)
		}
		runs, err := r.ListWorkflowRuns(ctx, fresh.ID, 10, nil)
		if err != nil || len(runs) != 0 {
			t.Fatalf("runs = %+v, %v", runs, err)
		}
		var oldRuns int
		if err := db.QueryRow(`SELECT count(*) FROM workflow_runs WHERE id = $1`, run.ID).Scan(&oldRuns); err != nil && !errors.Is(err, sql.ErrNoRows) {
			t.Fatal(err)
		}
		if oldRuns != 0 {
			t.Errorf("the old workflow's run outlived it")
		}
	})
}
