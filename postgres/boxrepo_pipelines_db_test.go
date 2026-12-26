package postgres

import (
	"context"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// The pipelines repo through BoxRepoService, the MCP repo tools' path: a
// definition file written there is checked as the adopt pass checks a push,
// committed, and taken in at once, against real rows.

const repoCaller core.UserID = "user-1"

// boxRepoFor is the box repo service over f's workspace and git.
func boxRepoFor(f *mirrorFixture) *workspace.BoxRepoService {
	ws := workspace.Workspace{Slug: f.slug}
	ws.OnVM = true
	ws.CustomerDomain = "*.customer.example.com"
	return &workspace.BoxRepoService{
		Workspaces:    &workspace.StaticResolver{Workspace: ws},
		Credentials:   &workspace.StaticBoxCredentials{Slug: f.slug, GitUsername: "admin", GitToken: "tok"},
		NewClient:     func(string, string, string) workspace.RepoFileClient { return f.git },
		PipelineFiles: f.pipes,
	}
}

const writtenRestAPI = `display_name: Users
source_type: rest_api
source_config:
  client:
    base_url: https://api.example.com
  resources:
    - name: users
      endpoint:
        path: users
dataset_name: users_raw
enabled: false
`

func TestPipelineDefinitionWrite(t *testing.T) {
	ctx := context.Background()
	f := newMirrorFixture(t, "pdefwrite")
	f.pipes.Importer = f.r
	svc := boxRepoFor(f)
	now := time.Now()

	p := &workspace.Pipeline{
		CustomerSlug: f.slug, Name: "orders", DisplayName: "Orders", SourceType: "sql_database",
		SourceConfig: []byte(`{"tables":["orders"]}`), SourceCredentials: []byte(`{"connection_string":"postgres://u:pw@db.example.com/app"}`),
		DatasetName: "raw", Enabled: true, CreatedAt: now, UpdatedAt: now,
	}
	if err := f.r.CreatePipeline(ctx, p); err != nil {
		t.Fatal(err)
	}
	if err := f.pipes.SyncCustomer(ctx, f.slug, nil); err != nil {
		t.Fatal(err)
	}
	const path = "pipelines/orders.yaml"
	f.git.repo("pipelines")["pipelines/orders.credentials.age"] = "-----BEGIN AGE ENCRYPTED FILE-----\n"
	f.git.repo("pipelines")[".fairtier/schema.json"] = "{}"

	t.Run("reads carry the pipeline's version and never a credential file", func(t *testing.T) {
		files, err := svc.ListFiles(ctx, repoCaller, "pipelines")
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range files {
			if strings.HasSuffix(e.Path, ".age") || strings.HasPrefix(e.Path, ".") {
				t.Errorf("listed %s", e.Path)
			}
		}
		got, err := svc.GetRepoFile(ctx, repoCaller, "pipelines", path)
		if err != nil {
			t.Fatal(err)
		}
		cur, _ := f.r.GetPipeline(ctx, p.ID)
		if got.PipelineID != p.ID || got.Version != cur.Version || got.Version == 0 {
			t.Errorf("read %s as pipeline %q version %d, want %q version %d", path, got.PipelineID, got.Version, p.ID, cur.Version)
		}
		for _, bad := range []string{"pipelines/orders.credentials.age", ".fairtier/schema.json"} {
			if _, err := svc.GetRepoFile(ctx, repoCaller, "pipelines", bad); err == nil {
				t.Errorf("read %s", bad)
			}
		}
	})

	t.Run("only definition files are written, and nothing is deleted", func(t *testing.T) {
		before := maps.Clone(f.git.repo("pipelines"))
		for _, bad := range []string{"pipelines/orders.credentials.age", "README.md", "pipelines/nested/x.yaml", ".fairtier/schema.json"} {
			if _, err := svc.PutFileChecked(ctx, repoCaller, "pipelines", bad, "x: 1\n", "", "m", workspace.Precondition{}); err == nil {
				t.Errorf("wrote %s", bad)
			}
		}
		if err := svc.DeleteFile(ctx, repoCaller, "pipelines", path, blobSHA(before[path]), "m"); err == nil {
			t.Error("deleted a definition file")
		}
		assertRepoUnchanged(t, f, before)
	})

	read := func(t *testing.T) workspace.RepoFile {
		t.Helper()
		got, err := svc.GetRepoFile(ctx, repoCaller, "pipelines", path)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	t.Run("a file the adopt pass would refuse is refused with its reason and not committed", func(t *testing.T) {
		cur := read(t)
		before := maps.Clone(f.git.repo("pipelines"))
		for name, tc := range map[string]struct{ content, want string }{
			"a key the schema does not name": {strings.Replace(cur.Content, "enabled: true", "enabled: true\nretries: 3", 1), "retries"},
			"another source type":            {strings.Replace(cur.Content, "source_type: sql_database", "source_type: rest_api", 1), "source type"},
			"a retired id: line":             {"id: " + string(p.ID) + "\n" + cur.Content, "id:"},
			"not YAML":                       {"source_type: [", "YAML"},
		} {
			_, err := svc.PutFileChecked(ctx, repoCaller, "pipelines", path, tc.content, cur.SHA, "m", workspace.IfVersion(cur.Version))
			var invalid *workspace.ErrInvalidSourceConfig
			if !errors.As(err, &invalid) || !strings.Contains(invalid.Msg, tc.want) {
				t.Errorf("%s: err = %v, want a refusal naming %q", name, err, tc.want)
			}
		}
		assertRepoUnchanged(t, f, before)
		if got, _ := f.r.GetPipeline(ctx, p.ID); got.Version != cur.Version {
			t.Errorf("a refused write moved the version to %d", got.Version)
		}
	})

	t.Run("the refusal is the one a push gets", func(t *testing.T) {
		cur := read(t)
		bad := strings.Replace(cur.Content, "enabled: true", "enabled: true\nretries: 3", 1)
		_, err := svc.PutFileChecked(ctx, repoCaller, "pipelines", path, bad, cur.SHA, "m", workspace.Precondition{})
		var invalid *workspace.ErrInvalidSourceConfig
		if !errors.As(err, &invalid) {
			t.Fatalf("err = %v", err)
		}
		reason := strings.TrimPrefix(invalid.Msg, "the workspace would not take this file in: ")

		// The same content pushed: the adopt pass refuses it in a notification.
		notes := &noteRecorder{}
		f.pipes.Notifications = notes
		defer func() { f.pipes.Notifications = nil }()
		files := f.git.repo("pipelines")
		files[path] = bad
		defer func() { files[path] = cur.Content }()
		if err := f.pipes.AdoptCustomer(ctx, f.slug); err != nil {
			t.Fatal(err)
		}
		if len(notes.got) != 1 || !strings.Contains(notes.got[0].Body, reason) {
			t.Errorf("push refused with %+v, the write with %q", notes.got, reason)
		}
	})

	t.Run("a stale version or sha is refused", func(t *testing.T) {
		cur := read(t)
		edited := strings.Replace(cur.Content, "enabled: true", "schedule: \"0 6 * * *\"\nenabled: true", 1)
		before := maps.Clone(f.git.repo("pipelines"))
		_, err := svc.PutFileChecked(ctx, repoCaller, "pipelines", path, edited, cur.SHA, "m", workspace.IfVersion(cur.Version-1))
		var conflict *workspace.ErrVersionConflict
		if !errors.As(err, &conflict) || conflict.Current != cur.Version {
			t.Errorf("stale version: err = %v", err)
		}
		if _, err := svc.PutFileChecked(ctx, repoCaller, "pipelines", path, edited, "0000", "m", workspace.IfVersion(cur.Version)); !errors.Is(err, workspace.ErrRepoFileChanged) {
			t.Errorf("stale sha: err = %v", err)
		}
		assertRepoUnchanged(t, f, before)
	})

	t.Run("a valid edit is committed and taken in at once", func(t *testing.T) {
		cur := read(t)
		edited := strings.Replace(cur.Content, "enabled: true", "schedule: \"0 6 * * *\"\nenabled: true", 1)
		res, err := svc.PutFileChecked(ctx, repoCaller, "pipelines", path, edited, cur.SHA, "Run it daily", workspace.IfVersion(cur.Version))
		if err != nil {
			t.Fatal(err)
		}
		got, err := f.r.GetPipeline(ctx, p.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Schedule != "0 6 * * *" {
			t.Fatalf("not adopted: schedule %q", got.Schedule)
		}
		if res.Pipeline == nil || !res.Pipeline.Adopted || res.Pipeline.PipelineID != p.ID || res.Pipeline.Version != got.Version || got.Version <= cur.Version {
			t.Errorf("result %+v, pipeline at version %d (was %d)", res.Pipeline, got.Version, cur.Version)
		}
		if string(got.SourceCredentials) == "" || !strings.Contains(string(got.SourceCredentials), "pw@") {
			t.Errorf("the adopted edit lost the stored credentials: %q", got.SourceCredentials)
		}
		if res.SHA != blobSHA(f.git.repo("pipelines")[path]) {
			t.Errorf("result sha %s is not the file's", res.SHA)
		}
	})

	t.Run("a new file creates the pipeline", func(t *testing.T) {
		const newPath = "pipelines/users.yaml"
		if _, err := svc.PutFileChecked(ctx, repoCaller, "pipelines", newPath, writtenRestAPI, "", "m", workspace.IfVersion(1)); err == nil {
			t.Error("a create naming a version was taken")
		}
		res, err := svc.PutFileChecked(ctx, repoCaller, "pipelines", newPath, writtenRestAPI, "", "Add users", workspace.Precondition{})
		if err != nil {
			t.Fatal(err)
		}
		got, err := f.r.GetPipelineByName(ctx, f.slug, "users")
		if err != nil {
			t.Fatal(err)
		}
		if res.Pipeline == nil || !res.Pipeline.Adopted || res.Pipeline.PipelineID != got.ID || res.Pipeline.Version != got.Version {
			t.Errorf("result %+v, pipeline %s at %d", res.Pipeline, got.ID, got.Version)
		}
		if got.DisplayName != "Users" || got.DatasetName != "users_raw" || got.Enabled {
			t.Errorf("imported %+v", got)
		}
	})

	t.Run("a copy under a dlt_name another pipeline has is refused", func(t *testing.T) {
		cur := read(t)
		before := maps.Clone(f.git.repo("pipelines"))
		if !strings.Contains(cur.Content, "dlt_name: ") {
			t.Fatalf("the rendered file names no dlt_name:\n%s", cur.Content)
		}
		copied := strings.Replace(cur.Content, "display_name: Orders", "display_name: Orders copy", 1)
		_, err := svc.PutFileChecked(ctx, repoCaller, "pipelines", "pipelines/orders-copy.yaml", copied, "", "m", workspace.Precondition{})
		var invalid *workspace.ErrInvalidSourceConfig
		if !errors.As(err, &invalid) || !strings.Contains(invalid.Msg, "dlt_name") {
			t.Errorf("err = %v", err)
		}
		assertRepoUnchanged(t, f, before)
	})

	t.Run("a new file is checked as written by hand, whatever its header says", func(t *testing.T) {
		before := maps.Clone(f.git.repo("pipelines"))
		forged := "# Rendered by the FairTier Console — a Console save overwrites this file.\n" +
			strings.Replace(writtenRestAPI, "dataset_name: users_raw", "dataset_name: uploads", 1)
		_, err := svc.PutFileChecked(ctx, repoCaller, "pipelines", "pipelines/forged.yaml", forged, "", "m", workspace.Precondition{})
		var invalid *workspace.ErrInvalidSourceConfig
		if !errors.As(err, &invalid) {
			t.Errorf("a reserved dataset behind a forged header: err = %v", err)
		}
		assertRepoUnchanged(t, f, before)
	})

	t.Run("a written file starts no data flow", func(t *testing.T) {
		before := maps.Clone(f.git.repo("pipelines"))
		agentFile := strings.Replace(writtenRestAPI, "display_name: Users", "display_name: Agent", 1)
		for name, tc := range map[string]struct{ content, want string }{
			"enabled: true": {strings.Replace(agentFile, "enabled: false", "enabled: true", 1), "starts disabled"},
			// The schema requires the key, so its absence is refused there.
			"enabled missing": {strings.Replace(agentFile, "enabled: false\n", "", 1), "enabled is required"},
		} {
			_, err := svc.PutFileChecked(ctx, repoCaller, "pipelines", "pipelines/agent-new.yaml", tc.content, "", "m", workspace.Precondition{})
			var invalid *workspace.ErrInvalidSourceConfig
			if !errors.As(err, &invalid) || !strings.Contains(invalid.Msg, tc.want) {
				t.Errorf("new file with %s: err = %v", name, err)
			}
		}
		assertRepoUnchanged(t, f, before)

		// Disabling is an edit like any other; enabling it again is not.
		cur := read(t)
		off := strings.Replace(cur.Content, "enabled: true", "enabled: false", 1)
		if _, err := svc.PutFileChecked(ctx, repoCaller, "pipelines", path, off, cur.SHA, "pause", workspace.IfVersion(cur.Version)); err != nil {
			t.Fatalf("disable: %v", err)
		}
		if got, _ := f.r.GetPipeline(ctx, p.ID); got.Enabled {
			t.Fatal("the disabling edit was not taken in")
		}
		cur = read(t)
		before = maps.Clone(f.git.repo("pipelines"))
		on := strings.Replace(cur.Content, "enabled: false", "enabled: true", 1)
		_, err := svc.PutFileChecked(ctx, repoCaller, "pipelines", path, on, cur.SHA, "resume", workspace.IfVersion(cur.Version))
		var invalid *workspace.ErrInvalidSourceConfig
		if !errors.As(err, &invalid) || !strings.Contains(invalid.Msg, "enabling stays a person's act") {
			t.Errorf("enabling edit: err = %v", err)
		}
		assertRepoUnchanged(t, f, before)
	})

	t.Run("the other repos take no version", func(t *testing.T) {
		if _, err := svc.PutFileChecked(ctx, repoCaller, "transformations", "models/a.sql", "select 1", "", "m", workspace.IfVersion(1)); err == nil {
			t.Error("a transformations write took an expected_version")
		}
	})

	t.Run("closed without PipelineFiles", func(t *testing.T) {
		closed := boxRepoFor(f)
		closed.PipelineFiles = nil
		if _, err := closed.ListFiles(ctx, repoCaller, "pipelines"); err == nil {
			t.Error("listed the pipelines repo")
		}
	})
}

func assertRepoUnchanged(t *testing.T, f *mirrorFixture, before map[string]string) {
	t.Helper()
	after := f.git.repo("pipelines")
	if len(after) != len(before) {
		t.Errorf("repo has %d files, had %d", len(after), len(before))
	}
	for k, v := range before {
		if after[k] != v {
			t.Errorf("%s changed", k)
		}
	}
}

type noteRecorder struct{ got []workspace.Notification }

func (n *noteRecorder) Notify(_ context.Context, note workspace.Notification) error {
	n.got = append(n.got, note)
	return nil
}
