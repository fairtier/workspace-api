package workspace_test

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

// Workspace as code, step 1, for transformations and workflows: the name (the
// API's slug) is fixed at create and is the file's stem; the display name is
// what a rename changes. Since release B the writer drops id: and name:, and
// names a transformation's trigger by the pipeline's name; readers take files
// with or without id:, and the trigger by the pipeline's id or name.

const acmeOrdersPipeline = "5c0ffee0-0000-4000-8000-0000000000a1"

func TestWorkflowService_Names(t *testing.T) {
	ctx := context.Background()

	t.Run("a create without a slug derives one; a taken one gets -2", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		first := fx.create(t, "Účty denně", "", pipeStep(pipeAcme))
		if first.Name != "ucty-denne" || first.DisplayName != "Účty denně" {
			t.Fatalf("name, display = %q, %q", first.Name, first.DisplayName)
		}
		second, err := fx.svc.CreateWorkflow(ctx, "user-acme", &workspace.Workflow{DisplayName: "ucty denne", Enabled: true, Steps: []workspace.WorkflowStep{pipeStep(pipe2)}})
		if err != nil || second.Name != "ucty-denne-2" {
			t.Fatalf("second: %+v, %v", second, err)
		}
		if got := workflowFiles(fx.repo); !slices.Equal(got, []string{"workflows/ucty-denne-2.yaml", "workflows/ucty-denne.yaml"}) {
			t.Errorf("files = %v", got)
		}
	})

	t.Run("a slug given is checked and kept", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		w, err := fx.svc.CreateWorkflow(ctx, "user-acme", &workspace.Workflow{Name: "nightly", Enabled: true, Steps: []workspace.WorkflowStep{pipeStep(pipeAcme)}})
		if err != nil || w.Name != "nightly" || w.DisplayName != "nightly" {
			t.Fatalf("got %+v, %v", w, err)
		}
		_, err = fx.svc.CreateWorkflow(ctx, "user-acme", &workspace.Workflow{Name: "Not_A_Label", Steps: []workspace.WorkflowStep{pipeStep(pipe2)}})
		var inv *workspace.ErrInvalidWorkflow
		if !errors.As(err, &inv) || inv.Field != "slug" {
			t.Fatalf("invalid slug: err = %v", err)
		}
	})

	t.Run("an update keeps the name, refuses another, and renames the display name", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		w := fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		_, err := fx.svc.UpdateWorkflow(ctx, "user-acme", &workspace.Workflow{ID: w.ID, Name: "daily", DisplayName: "Daily", Steps: []workspace.WorkflowStep{pipeStep(pipeAcme)}})
		var inv *workspace.ErrInvalidWorkflow
		if !errors.As(err, &inv) || inv.Field != "slug" {
			t.Fatalf("a name change: err = %v", err)
		}
		got, err := fx.svc.UpdateWorkflow(ctx, "user-acme", &workspace.Workflow{ID: w.ID, Name: "nightly", Steps: []workspace.WorkflowStep{pipeStep(pipeAcme)}})
		if err != nil || got.Name != "nightly" || got.DisplayName != "Nightly" {
			t.Fatalf("the same name, no display name: %+v, %v", got, err)
		}
		if got, err = fx.svc.UpdateWorkflow(ctx, "user-acme", &workspace.Workflow{ID: w.ID, DisplayName: "Night owl", Steps: []workspace.WorkflowStep{pipeStep(pipeAcme)}}); err != nil || got.Name != "nightly" {
			t.Fatalf("a display rename: %+v, %v", got, err)
		}
		if files := workflowFiles(fx.repo); !slices.Equal(files, []string{nightlyPath}) {
			t.Errorf("a display rename moved the file: %v", files)
		}
	})

	t.Run("get by name", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		w := fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		got, _, err := fx.svc.GetWorkflowByName(ctx, "user-acme", "nightly")
		if err != nil || got.ID != w.ID {
			t.Fatalf("got %+v, %v", got, err)
		}
		for _, name := range []string{"Nightly", "other"} {
			if _, _, err := fx.svc.GetWorkflowByName(ctx, "user-acme", name); !errors.Is(err, workspace.ErrWorkflowNotFound) {
				t.Errorf("%q: err = %v", name, err)
			}
		}
		if _, _, err := fx.svc.GetWorkflowByName(ctx, "user-evil", "nightly"); !errors.Is(err, workspace.ErrWorkflowNotFound) {
			t.Errorf("another workspace: err = %v", err)
		}
	})

	// nightly deleted, nightly created again: a new workflow at the same path.
	t.Run("delete and recreate the same name", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		old := fx.create(t, "Nightly", "", pipeStep(pipeAcme))
		if err := fx.svc.DeleteWorkflow(ctx, "user-acme", old.ID, workspace.Precondition{}); err != nil {
			t.Fatal(err)
		}
		fresh := fx.create(t, "Nightly", "", pipeStep(pipe2))
		if fresh.ID == old.ID || fresh.Name != "nightly" {
			t.Fatalf("old %s, fresh %s (%s)", old.ID, fresh.ID, fresh.Name)
		}
		if fx.renders.rows[fresh.ID].Path != nightlyPath {
			t.Errorf("render row does not name the new workflow: %+v", fx.renders.rows[fresh.ID])
		}
		fx.notes.notes = nil
		fx.adopt(t)
		if len(fx.store.workflows) != 1 || len(fx.notes.notes) != 0 {
			t.Errorf("workflows %d, notes %v", len(fx.store.workflows), titles(fx.notes.notes))
		}
	})
}

// A box whose database starts empty (rebuilt after an outage) is hydrated
// from its files: each workflow takes its stem as its name and
// display_name: as its display name, and its steps resolve. A file still in
// release A's shape (id:, name:) is refused, saying what to change; every
// box's converge rewrote those files in release B.
func TestWorkflowMirror_HydratesNamesFromFiles(t *testing.T) {
	box := newWorkflowMirrorFixture(t)
	box.repo.files["workflows/nightly-run.yaml"] = renderedHeader + "display_name: Nightly run\nschedule: 0 2 * * *\nenabled: true\nsteps:\n    - pipeline: orders\n    - transformation: nightly-marts\n"
	box.repo.shas["workflows/nightly-run.yaml"] = "rendered1"
	box.repo.files["workflows/hourly.yaml"] = "display_name: Hourly\nsteps:\n  - pipeline: customers\n"
	box.repo.shas["workflows/hourly.yaml"] = "hand1"
	box.repo.files["workflows/old.yaml"] = renderedHeader + "id: 00000000-0000-4000-8000-0000000000aa\nname: Old\nsteps:\n    - pipeline: orders\n"
	box.repo.shas["workflows/old.yaml"] = "old1"
	box.adopt(t)

	byName := map[string]*workspace.Workflow{}
	for _, x := range box.store.workflows {
		byName[x.Name] = x
	}
	if got := byName["nightly-run"]; got == nil || got.DisplayName != "Nightly run" || len(got.Steps) != 2 {
		t.Fatalf("hydrated %+v", got)
	}
	if got := byName["hourly"]; got == nil || got.DisplayName != "Hourly" || got.Steps[0].PipelineID != pipe2 {
		t.Fatalf("hand-written file: %+v", got)
	}
	if _, ok := byName["old"]; ok || countNotes(box.notes.notes, "has an id: line") != 1 {
		t.Fatalf("release A file: imported %v, notes %+v", ok, box.notes.notes)
	}
	box.notes.notes = nil
	box.sync(t)
	box.adopt(t)
	if len(box.store.workflows) != 2 || countNotes(box.notes.notes, "has an id: line") != 0 {
		t.Errorf("workflows = %d, notes = %v; want 2 and no repeat", len(box.store.workflows), box.notes.notes)
	}
	if _, ok := box.repo.files["workflows/old.yaml"]; !ok {
		t.Error("a refused file must be kept for its author to fix")
	}
}

func TestWorkflowMirror_NewFileNeedsALabelPath(t *testing.T) {
	fx := newWorkflowMirrorFixture(t)
	const path = "workflows/Morning_Run.yaml"
	fx.repo.files[path] = "display_name: Morning\nsteps:\n  - pipeline: orders\n"
	fx.repo.shas[path] = "agent1"
	fx.adopt(t)
	if len(fx.store.workflows) != 0 {
		t.Fatalf("imported %d workflows from a path that is no name", len(fx.store.workflows))
	}
	if len(fx.notes.notes) != 1 || !strings.Contains(fx.notes.notes[0].Body, "not a valid workflow name") {
		t.Errorf("notifications = %+v", fx.notes.notes)
	}
}

func TestTransformationService_Names(t *testing.T) {
	ctx := context.Background()
	newSvc := func(existing []workspace.Transformation, saved *[]workspace.Transformation) *workspace.TransformationService {
		return &workspace.TransformationService{
			Workspaces: acmeCustomerReader(),
			Transformations: &mockTransformationRepo{
				listTransformationsByCustomerFn: func(context.Context, string) ([]workspace.Transformation, error) {
					return existing, nil
				},
				createTransformationFn: func(_ context.Context, t *workspace.Transformation) error {
					*saved = append(*saved, *t)
					return nil
				},
			},
			Pipelines: &mockPipelineReader{
				getPipelineFn: func(_ context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
					if id == acmeOrdersPipeline {
						return &workspace.Pipeline{ID: id, CustomerSlug: "acme", Name: "orders"}, nil
					}
					return nil, workspace.ErrPipelineNotFound
				},
				pipelines: []workspace.Pipeline{{ID: acmeOrdersPipeline, CustomerSlug: "acme", Name: "orders"}},
			},
		}
	}

	t.Run("derived, -2 when taken, a given one checked", func(t *testing.T) {
		var saved []workspace.Transformation
		svc := newSvc([]workspace.Transformation{{Name: "nightly-marts"}}, &saved)
		got, err := svc.CreateTransformation(ctx, "u", &workspace.Transformation{DisplayName: "Nightly Marts"})
		if err != nil || got.Name != "nightly-marts-2" || got.DisplayName != "Nightly Marts" {
			t.Fatalf("got %+v, %v", got, err)
		}
		if _, err := svc.CreateTransformation(ctx, "u", &workspace.Transformation{Name: "-bad"}); !isInvalidTransformation(err, "slug") {
			t.Fatalf("invalid slug: err = %v", err)
		}
		got, err = svc.CreateTransformation(ctx, "u", &workspace.Transformation{Name: "marts"})
		if err != nil || got.Name != "marts" || got.DisplayName != "marts" {
			t.Fatalf("slug only: %+v, %v", got, err)
		}
	})

	t.Run("trigger by the pipeline's slug", func(t *testing.T) {
		var saved []workspace.Transformation
		svc := newSvc(nil, &saved)
		got, err := svc.CreateTransformation(ctx, "u", &workspace.Transformation{DisplayName: "Marts", TriggerAfterPipelineName: "orders"})
		if err != nil || got.TriggerAfterPipelineID != acmeOrdersPipeline {
			t.Fatalf("got %+v, %v", got, err)
		}
		// By id, the name is filled in for the response.
		got, err = svc.CreateTransformation(ctx, "u", &workspace.Transformation{DisplayName: "Marts 2", TriggerAfterPipelineID: acmeOrdersPipeline})
		if err != nil || got.TriggerAfterPipelineName != "orders" {
			t.Fatalf("by id: %+v, %v", got, err)
		}
		if _, err := svc.CreateTransformation(ctx, "u", &workspace.Transformation{DisplayName: "X", TriggerAfterPipelineName: "nope"}); !isInvalidTransformation(err, "trigger_after_pipeline_slug") {
			t.Fatalf("unknown slug: err = %v", err)
		}
		if _, err := svc.CreateTransformation(ctx, "u", &workspace.Transformation{DisplayName: "X", TriggerAfterPipelineName: "orders", TriggerAfterPipelineID: "5c0ffee0-0000-4000-8000-0000000000ff"}); !isInvalidTransformation(err, "trigger_after_pipeline_slug") {
			t.Fatalf("slug and id disagree: err = %v", err)
		}
	})

	t.Run("an update refuses another name", func(t *testing.T) {
		existing := &workspace.Transformation{ID: "t1", CustomerSlug: "acme", Name: "marts", DisplayName: "Marts"}
		svc := &workspace.TransformationService{
			Workspaces: acmeCustomerReader(),
			Transformations: &mockTransformationRepo{
				getTransformationFn: func(context.Context, workspace.TransformationID) (*workspace.Transformation, error) {
					return existing, nil
				},
			},
		}
		if _, err := svc.UpdateTransformation(ctx, "u", &workspace.Transformation{ID: "t1", Name: "other"}); !isInvalidTransformation(err, "slug") {
			t.Fatalf("err = %v", err)
		}
	})
}

func isInvalidTransformation(err error, field string) bool {
	var inv *workspace.ErrInvalidTransformation
	return errors.As(err, &inv) && inv.Field == field
}

func TestTransformationMirror_ImportsByPath(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name, path, content, wantName, wantDisplay, wantReason string
		wantTrigger                                            workspace.PipelineID
	}{
		{
			name:        "no id, newer keys, trigger by name",
			path:        "transformations/marts.yaml",
			content:     "display_name: Marts\nrepo_ref: main\ntrigger_after_pipeline: orders\nenabled: true\n",
			wantName:    "marts",
			wantDisplay: "Marts",
			wantTrigger: acmeOrdersPipeline,
		},
		{
			name:       "release A shape: id: is refused (step 8)",
			path:       "transformations/nightly.yaml",
			content:    "id: " + importTransformationID + "\ndisplay_name: Nightly\nrepo_ref: main\nenabled: true\n",
			wantReason: "remove it",
		},
		{
			name:       "release A shape: name: is refused (step 8)",
			path:       "transformations/nightly.yaml",
			content:    "name: Nightly\nrepo_ref: main\nenabled: true\n",
			wantReason: "rename it to display_name:",
		},
		{
			name:       "release A shape: a trigger by id is refused (step 8)",
			path:       "transformations/nightly.yaml",
			content:    "display_name: Nightly\nrepo_ref: main\ntrigger_after_pipeline: " + string(acmeOrdersPipeline) + "\nenabled: true\n",
			wantReason: "names no pipeline",
		},
		{
			name:        "no display name: the name",
			path:        "transformations/bare.yaml",
			content:     "repo_ref: main\nenabled: true\n",
			wantName:    "bare",
			wantDisplay: "bare",
		},
		{
			name:       "a path that is no name",
			path:       "transformations/Bad_Name.yaml",
			content:    "display_name: Bad\nrepo_ref: main\nenabled: true\n",
			wantReason: "not a valid transformation name",
		},
		{
			name:       "a trigger no pipeline has",
			path:       "transformations/lost.yaml",
			content:    "display_name: Lost\nrepo_ref: main\ntrigger_after_pipeline: nowhere\nenabled: true\n",
			wantReason: "names no pipeline",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := newFakeMirrorRepo(map[string]string{tc.path: tc.content})
			imp := &fakeTransformationImporter{}
			m, _ := boxTransformationMirror(repo, nil, imp)
			var logged strings.Builder
			m.Logger = newCaptureLogger(&logged)
			if err := m.AdoptCustomer(ctx, "acme"); err != nil {
				t.Fatal(err)
			}
			if tc.wantReason != "" {
				if len(imp.imported) != 0 || !strings.Contains(logged.String(), tc.wantReason) {
					t.Fatalf("imported %+v, log %q, want a refusal %q", imp.imported, logged.String(), tc.wantReason)
				}
				return
			}
			if len(imp.imported) != 1 {
				t.Fatalf("imported %d, log %q", len(imp.imported), logged.String())
			}
			got := imp.imported[0]
			if got.Name != tc.wantName || got.DisplayName != tc.wantDisplay || got.TriggerAfterPipelineID != tc.wantTrigger {
				t.Errorf("imported %+v", got)
			}
		})
	}
}

func TestTransformationMirror_AdoptsNewerKeys(t *testing.T) {
	const path = "transformations/nightly-marts.yaml"
	repo := newFakeMirrorRepo(nil)
	store := newFakeTransformationRenderStore()
	notifier := &fakeNotifier{}
	transformations := []workspace.Transformation{nightlyMarts()}
	m := transformationMirrorFor(boxCustomer(), repo, store, notifier, &transformations)
	if err := m.SyncCustomer(context.Background(), "acme", nil); err != nil {
		t.Fatal(err)
	}
	repo.tamper(path, "display_name: Marts nightly\nrepo_ref: main\ntrigger_after_pipeline: orders\nenabled: true\n")
	if err := m.AdoptCustomer(context.Background(), "acme"); err != nil {
		t.Fatal(err)
	}
	got := transformations[0]
	if got.Name != "nightly-marts" || got.DisplayName != "Marts nightly" || got.TriggerAfterPipelineID != acmeOrdersPipeline {
		t.Fatalf("adopted %+v (notes %+v)", got, notifier.notes)
	}
	// Release B's writer: no id:, display_name:, the trigger by name.
	if err := m.SyncCustomer(context.Background(), "acme", nil); err != nil {
		t.Fatal(err)
	}
	if f := repo.files[path]; strings.Contains(f, "id:") || !strings.Contains(f, "display_name: Marts nightly\n") || !strings.Contains(f, "trigger_after_pipeline: orders\n") {
		t.Errorf("rendered:\n%s", f)
	}
}

// newCaptureLogger logs as text into b, for tests that read why a file was
// not imported.
func newCaptureLogger(b *strings.Builder) *slog.Logger {
	return slog.New(slog.NewTextHandler(b, nil))
}

// A workflow file in a folder below workflows/ names no workflow: it is
// refused, and never collected as the file of the workflow its base name
// matches.
func TestWorkflowMirror_NestedFileIsNeitherImportedNorOwned(t *testing.T) {
	fx := newWorkflowMirrorFixture(t)
	fx.create(t, "Nightly", "", pipeStep(pipeAcme))
	const nested = "workflows/archive/nightly.yaml"
	fx.repo.files[nested] = "display_name: Old nightly\nsteps:\n  - pipeline: customers\n"
	fx.repo.shas[nested] = "nested1"
	fx.notes.notes = nil
	fx.adopt(t)
	fx.sync(t)
	fx.adopt(t)
	if _, ok := fx.repo.files[nested]; !ok {
		t.Fatal("the nested file was deleted")
	}
	if len(fx.store.workflows) != 1 {
		t.Errorf("workflows = %d, want 1", len(fx.store.workflows))
	}
	if len(fx.notes.notes) != 1 || !strings.Contains(fx.notes.notes[0].Body, "directly in workflows/") {
		t.Errorf("notifications = %+v", fx.notes.notes)
	}
}

func TestTransformationMirror_TakenNameIsRefusedUnlessItsOwnFile(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name, path, content, wantReason string
	}{
		{
			name:       "nested",
			path:       "transformations/team/orders.yaml",
			content:    "display_name: Orders\nrepo_ref: main\nenabled: true\n",
			wantReason: "directly in transformations/",
		},
		{
			// marts has its file elsewhere (a render row), so an id-less
			// transformations/marts.yaml is not its own.
			name:       "the name of a tracked transformation",
			path:       "transformations/marts.yaml",
			content:    "display_name: Other marts\nrepo_ref: main\nenabled: true\n",
			wantReason: "another transformation already has the name",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const ownPath = "transformations/marts-5c0ffee0.yaml"
			existing := workspace.Transformation{ID: "5c0ffee0-0000-4000-8000-0000000000c3", CustomerSlug: "acme", Name: "marts", DisplayName: "Marts", RepoRef: "main", Enabled: true}
			repo := newFakeMirrorRepo(map[string]string{tc.path: tc.content})
			repo.files[ownPath] = "display_name: Marts\nrepo_ref: main\nenabled: true\n"
			repo.shas[ownPath] = "r1"
			imp := &fakeTransformationImporter{}
			m, renders := boxTransformationMirror(repo, []workspace.Transformation{existing}, imp)
			renders.rows[existing.ID] = workspace.TransformationDefinitionRender{TransformationID: existing.ID, Path: ownPath, BlobSHA: "r1"}
			var logged strings.Builder
			m.Logger = newCaptureLogger(&logged)
			if err := m.AdoptCustomer(ctx, "acme"); err != nil {
				t.Fatal(err)
			}
			if len(imp.imported) != 0 || !strings.Contains(logged.String(), tc.wantReason) {
				t.Fatalf("imported %+v, log %q, want a refusal %q", imp.imported, logged.String(), tc.wantReason)
			}
		})
	}
}

// countNotes counts the notifications whose body contains sub.
func countNotes(notes []workspace.Notification, sub string) int {
	n := 0
	for _, x := range notes {
		if strings.Contains(x.Body, sub) {
			n++
		}
	}
	return n
}

// A new transformation file its schema refuses is someone's definition, so
// the refusal is a notification, once per commit of the file.
func TestTransformationMirror_ImportSchemaRefusalNotifies(t *testing.T) {
	ctx := context.Background()
	repo := newFakeMirrorRepo(map[string]string{"transformations/nightly.yaml": "display_name: Nightly\nselector: marts\nenabled: true\n"})
	imp := &fakeTransformationImporter{}
	m, _ := boxTransformationMirror(repo, nil, imp)
	notes := &fakeNotifier{}
	m.Notifications = notes
	for range 2 {
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
	}
	if len(imp.imported) != 0 || len(notes.notes) != 1 || !strings.Contains(notes.notes[0].Body, "selector") {
		t.Fatalf("imported %+v, notes %+v", imp.imported, notes.notes)
	}
}
