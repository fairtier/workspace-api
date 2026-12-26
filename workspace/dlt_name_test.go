package workspace_test

import (
	"context"
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

// The cases were checked against dlt 1.34's own rule
// (FileStorage.validate_file_name_component); migration 000013 applies the
// same one in SQL (postgres TestPipelineDltNameMigration).
func TestValidDltPipelineName(t *testing.T) {
	for name, want := range map[string]bool{
		"merge-check":        true, // a valid pipeline name, though no schema name
		"Basic Auth test":    true,
		"google-sheet-test":  true,
		"My File":            true,
		"NYC Taxi Trips":     true,
		"ä日本#'&+=@!$()[]~^`": true,
		"NUL1":               true,
		"COM10":              true,
		"merge-0.27-check":   false, // dlt PV1100
		"50%":                false,
		"a{b}":               false,
		"a/b":                false,
		`a"b`:                false,
		"a:b":                false,
		"a\tb":               false,
		"a\x7fb":             false,
		"":                   false,
		" lead":              false,
		"trail ":             false,
		"con":                false,
		"CLOCK$":             false,
		"lpt²":               false,
	} {
		if got := workspace.ValidDltPipelineName(name); got != want {
			t.Errorf("ValidDltPipelineName(%q) = %v, want %v", name, got, want)
		}
	}
}

func TestIDDltName(t *testing.T) {
	got := workspace.IDDltName("3F2B8C1E-0A4D-4B1E-9D3A-2C5E7F9A1B3D")
	if got != "pipeline_3f2b8c1e0a4d4b1e9d3a2c5e7f9a1b3d" {
		t.Fatalf("IDDltName = %q, want what Postgres and the worker derive", got)
	}
	if !workspace.ValidDltPipelineName(got) {
		t.Fatal("an id's dlt name must be one dlt accepts")
	}
}

func TestPipelineFileCarriesTheDltName(t *testing.T) {
	pipe := importPipeline()
	pipe.DisplayName = "merge-0.27-check"
	pipe.DltName = workspace.IDDltName(pipe.ID)
	repo := renderedRepo(t, []workspace.Pipeline{pipe})
	content := repo.files["pipelines/orders.yaml"]
	if !strings.Contains(content, "\ndlt_name: "+pipe.DltName+"\n") {
		t.Fatalf("rendered file has no dlt_name line:\n%s", content)
	}
}

// A file that names no dlt name is one the worker has been running under its
// display name, or under its id's name when dlt refuses the display name: the
// import keeps that one, so no load state is left behind.
func TestPipelineMirror_ImportDltName(t *testing.T) {
	ctx := context.Background()
	importOne := func(t *testing.T, edit func(string) string, pipe workspace.Pipeline) []workspace.Pipeline {
		t.Helper()
		repo := renderedRepo(t, []workspace.Pipeline{pipe})
		for path, content := range repo.files {
			if strings.HasSuffix(path, ".yaml") {
				repo.tamper(path, edit(content))
			}
		}
		imp := &fakeImporter{}
		m, _ := boxMirror(repo, nil, imp)
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		return imp.imported
	}
	keep := func(s string) string { return s }

	t.Run("the file's own", func(t *testing.T) {
		pipe := importPipeline()
		pipe.DltName = "pipeline_0123"
		got := importOne(t, keep, pipe)
		if len(got) != 1 || got[0].DltName != "pipeline_0123" {
			t.Fatalf("imported = %+v, want dlt name pipeline_0123", got)
		}
	})
	t.Run("none: the display name", func(t *testing.T) {
		pipe := importPipeline()
		pipe.DisplayName = "merge-check"
		got := importOne(t, keep, pipe)
		if len(got) != 1 || got[0].DltName != "merge-check" {
			t.Fatalf("imported = %+v, want dlt name merge-check", got)
		}
	})
	t.Run("none, and a display name dlt refuses: the minted id's", func(t *testing.T) {
		pipe := importPipeline()
		pipe.DisplayName = "merge-0.27-check"
		got := importOne(t, keep, pipe)
		// Postgres names the row after the id it mints.
		if len(got) != 1 || got[0].DltName != "" {
			t.Fatalf("imported = %+v, want no dlt name, for the store to derive", got)
		}
	})
	t.Run("a file of before release B, with id:, is refused", func(t *testing.T) {
		pipe := importPipeline()
		withID := func(s string) string {
			return strings.Replace(s, "display_name:", "id: "+importPipelineID+"\ndisplay_name:", 1)
		}
		if got := importOne(t, withID, pipe); len(got) != 0 {
			t.Fatalf("imported = %+v, want the file refused", got)
		}
	})
	t.Run("one another pipeline has is refused", func(t *testing.T) {
		other := importPipeline()
		other.ID, other.Name, other.DisplayName, other.DltName = "5b1c7d2e-1f3a-4c6b-8e9d-0a1b2c3d4e5f", "orders-old", "Orders old", "orders"
		pipe := importPipeline()    // no dlt_name line, so the display name...
		pipe.DisplayName = "orders" // ...which the renamed pipeline still runs under
		repo := renderedRepo(t, []workspace.Pipeline{pipe})
		imp := &fakeImporter{}
		m, _ := boxMirror(repo, []workspace.Pipeline{other}, imp)
		notifier := &fakeNotifier{}
		m.Notifications = notifier
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(imp.imported) != 0 || len(notifier.notes) != 1 || !strings.Contains(notifier.notes[0].Body, "dlt_name orders") {
			t.Fatalf("imported = %+v, notes = %+v; want a refusal", imp.imported, notifier.notes)
		}
	})
	t.Run("one dlt refuses is not imported", func(t *testing.T) {
		pipe := importPipeline()
		pipe.DltName = "orders.v2"
		got := importOne(t, keep, pipe)
		if len(got) != 0 {
			t.Fatalf("imported = %+v, want none", got)
		}
	})
}

func TestPipelineMirror_AdoptKeepsTheDltName(t *testing.T) {
	ctx := context.Background()
	const path = "pipelines/orders.yaml"
	setup := func(t *testing.T, pipe workspace.Pipeline) (*fakeMirrorRepo, *fakeNotifier, *workspace.PipelineMirror, *[]workspace.Pipeline) {
		t.Helper()
		repo := newFakeMirrorRepo(nil)
		notifier := &fakeNotifier{}
		m := mirrorFor(boxCustomer(), repo, []workspace.Pipeline{pipe})
		m.DefinitionRenders = newFakeDefRenderStore()
		m.Notifications = notifier
		m.Ownership = newFakeOwnershipStore()
		if err := m.SyncCustomer(ctx, "acme", nil); err != nil {
			t.Fatal(err)
		}
		var updated []workspace.Pipeline
		m.Pipelines = &mockPipelineRepo{
			listPipelinesByCustomerFn: func(context.Context, string) ([]workspace.Pipeline, error) {
				return []workspace.Pipeline{pipe}, nil
			},
			getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
				c := pipe
				return &c, nil
			},
			updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
				updated = append(updated, *p)
				return nil
			},
		}
		return repo, notifier, m, &updated
	}
	pipeline := func(dltName string) workspace.Pipeline {
		p := importPipeline()
		p.DltName = dltName
		return p
	}

	t.Run("an edit of the dlt name is refused", func(t *testing.T) {
		repo, notifier, m, updated := setup(t, pipeline("pipeline_0123"))
		repo.tamper(path, strings.Replace(repo.files[path], "dlt_name: pipeline_0123", "dlt_name: orders", 1))
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 0 || len(notifier.notes) != 1 || !strings.Contains(notifier.notes[0].Body, "dlt_name: pipeline_0123") {
			t.Fatalf("updates = %+v, notes = %+v; want a refusal naming the line to put back", *updated, notifier.notes)
		}
	})
	t.Run("a file of before release B, with id: and name:, is refused, saying what to do", func(t *testing.T) {
		repo, notifier, m, updated := setup(t, pipeline("pipeline_0123"))
		edited := strings.Replace(repo.files[path], "display_name: Orders\n", "id: "+importPipelineID+"\nname: Orders v2\n", 1)
		repo.tamper(path, edited)
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 0 || len(notifier.notes) != 1 || !strings.Contains(notifier.notes[0].Body, "remove it") {
			t.Fatalf("updates = %+v, notes = %+v; want the edit refused, saying to remove id:", *updated, notifier.notes)
		}
		repo.tamper(path, strings.Replace(edited, "id: "+importPipelineID+"\n", "", 1))
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 0 || len(notifier.notes) != 2 || !strings.Contains(notifier.notes[1].Body, "rename it to display_name:") {
			t.Fatalf("updates = %+v, notes = %+v; want name: refused, saying to rename it", *updated, notifier.notes)
		}
	})
	t.Run("a rename in the file keeps the dlt name", func(t *testing.T) {
		repo, _, m, updated := setup(t, pipeline("pipeline_0123"))
		repo.tamper(path, strings.Replace(repo.files[path], "display_name: Orders", "display_name: Orders v2", 1))
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 1 || (*updated)[0].DisplayName != "Orders v2" || (*updated)[0].Name != "orders" {
			t.Fatalf("updates = %+v, want the rename adopted", *updated)
		}
	})
	t.Run("a file without an id: line is adopted by its path", func(t *testing.T) {
		repo, _, m, updated := setup(t, pipeline("pipeline_0123"))
		if strings.Contains(repo.files[path], "id: ") {
			t.Fatalf("release B renders no id: line:\n%s", repo.files[path])
		}
		edited := strings.Replace(repo.files[path], "display_name: Orders\n", "display_name: Orders (EU)\n", 1)
		if edited == repo.files[path] {
			t.Fatalf("fixture has no display_name line:\n%s", edited)
		}
		repo.tamper(path, edited)
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 1 || (*updated)[0].Name != "orders" || (*updated)[0].DisplayName != "Orders (EU)" {
			t.Fatalf("updates = %+v, want the edit adopted", *updated)
		}
	})
	t.Run("a file rendered before the field is adopted while the worker's name is the same", func(t *testing.T) {
		repo, _, m, updated := setup(t, pipeline("Orders"))
		edited := strings.Replace(repo.files[path], "dlt_name: Orders\n", "", 1)
		edited = strings.Replace(edited, `schedule: 0 6 * * *`, `schedule: 0 7 * * *`, 1)
		repo.tamper(path, edited)
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 1 {
			t.Fatalf("updates = %+v, want the edit adopted:\n%s", *updated, edited)
		}
	})
	t.Run("a file without one that the worker would run under another name is refused", func(t *testing.T) {
		repo, notifier, m, updated := setup(t, pipeline("pipeline_0123"))
		edited := strings.Replace(repo.files[path], "dlt_name: pipeline_0123\n", "", 1)
		if edited == repo.files[path] {
			t.Fatalf("fixture has no dlt_name line:\n%s", edited)
		}
		repo.tamper(path, edited)
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 0 || len(notifier.notes) != 1 || !strings.Contains(notifier.notes[0].Body, "dlt_name: pipeline_0123") {
			t.Fatalf("updates = %+v, notes = %+v; want a refusal", *updated, notifier.notes)
		}
	})
}
