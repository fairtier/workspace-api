package workspace_test

import (
	"context"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

// Every converge keeps each kind's schema where the rendered files' modeline
// points, writes it only when it differs, and puts back an edited one.
func TestMirrors_ConvergeTheDefinitionSchemas(t *testing.T) {
	ctx := context.Background()
	check := func(t *testing.T, kind workspace.DefinitionKind, repo *fakeMirrorRepo, sync func()) {
		t.Helper()
		path := ".fairtier/schemas/" + kind.SchemaFileName()
		want, err := workspace.DefinitionSchemaJSON(kind)
		if err != nil {
			t.Fatal(err)
		}
		sync()
		if repo.files[path] != string(want) {
			t.Fatalf("%s not written", path)
		}
		puts := repo.puts
		sync()
		if repo.puts != puts {
			t.Errorf("an unchanged schema was written again (%d puts)", repo.puts-puts)
		}
		repo.tamper(path, "{}")
		sync()
		if repo.files[path] != string(want) {
			t.Errorf("an edited %s was not put back", path)
		}
	}
	t.Run("pipeline", func(t *testing.T) {
		repo := newFakeMirrorRepo(nil)
		m := mirrorFor(boxCustomer(), repo, nil)
		check(t, workspace.DefinitionPipeline, repo, func() {
			if err := m.SyncCustomer(ctx, "acme", nil); err != nil {
				t.Fatal(err)
			}
		})
	})
	t.Run("transformation", func(t *testing.T) {
		repo := newFakeMirrorRepo(nil)
		transformations := []workspace.Transformation{nightlyMarts()}
		m := transformationMirrorFor(boxCustomer(), repo, newFakeTransformationRenderStore(), &fakeNotifier{}, &transformations)
		check(t, workspace.DefinitionTransformation, repo, func() {
			if err := m.SyncCustomer(ctx, "acme", nil); err != nil {
				t.Fatal(err)
			}
		})
	})
	t.Run("workflow", func(t *testing.T) {
		fx := newWorkflowMirrorFixture(t)
		check(t, workspace.DefinitionWorkflow, fx.repo, func() { fx.sync(t) })
	})
}
