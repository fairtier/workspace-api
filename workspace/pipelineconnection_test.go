package workspace_test

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

// connectionList is a workspace's connections, listed as the store does.
type connectionList []workspace.Connection

func (l connectionList) CreateConnection(context.Context, *workspace.Connection) error { return nil }

func (l connectionList) ReauthorizeConnection(context.Context, string, string, json.RawMessage, workspace.Precondition) (int64, error) {
	return 0, nil
}

func (l connectionList) GetConnection(_ context.Context, _, id string) (*workspace.Connection, error) {
	for i := range l {
		if l[i].ID == id {
			return &l[i], nil
		}
	}
	return nil, workspace.ErrConnectionNotFound
}

func (l connectionList) ListConnections(context.Context, string) ([]workspace.Connection, error) {
	return l, nil
}

func (l connectionList) DeleteConnection(context.Context, string, string, workspace.Precondition) error {
	return nil
}

func (l connectionList) GetConnectionByName(_ context.Context, _, name string) (*workspace.Connection, error) {
	for i := range l {
		if l[i].Name == name {
			return &l[i], nil
		}
	}
	return nil, workspace.ErrConnectionNotFound
}

func (l connectionList) UpdateConnectionDisplayName(context.Context, string, string, string, workspace.Precondition) (int64, error) {
	return 0, nil
}

func googleConn(id, name string) workspace.Connection {
	return workspace.Connection{
		ID: id, CustomerSlug: "acme", Type: workspace.ConnectionTypeGoogle, Name: name, DisplayName: name, Status: "active",
		Credentials: json.RawMessage(`{"refresh_token":"1//r-` + id + `","email":"` + name + `","client_id":"cid"}`),
	}
}

// googleConnScopes is a google connection that records the scopes it was
// granted.
func googleConnScopes(id, name string, scopes ...string) workspace.Connection {
	c := googleConn(id, name)
	sc, _ := json.Marshal(scopes)
	c.Credentials = json.RawMessage(`{"refresh_token":"1//r-` + id + `","email":"` + name + `","client_id":"cid","scopes":` + string(sc) + `}`)
	return c
}

func keysOf(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

const sheetsConfig = `{"range_names":["Sheet1!A1:D"],"spreadsheet_url_or_id":"https://docs.google.com/spreadsheets/d/1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms"}`

func sheetsPipeline() workspace.Pipeline {
	return workspace.Pipeline{
		ID: "7c2d9e4f-5a6b-4c7d-8e9f-0a1b2c3d4e5f", CustomerSlug: "acme", Name: "budget", DisplayName: "Budget", DltName: "pipeline_budget",
		SourceType: "google_sheets", SourceConfig: json.RawMessage(sheetsConfig),
		DatasetName: "raw_budget", Enabled: true,
	}
}

const sheetsFile = "display_name: Budget\ndlt_name: pipeline_budget\n%CONN%source_type: google_sheets\n" +
	"source_config:\n  range_names: ['Sheet1!A1:D']\n  spreadsheet_url_or_id: https://docs.google.com/spreadsheets/d/1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms\n" +
	"dataset_name: raw_budget\nenabled: true\n"

func sheetsFileWith(connection string) string {
	line := ""
	if connection != "" {
		line = "connection: " + connection + "\n"
	}
	return strings.Replace(sheetsFile, "%CONN%", line, 1)
}

func connectionRef(t *testing.T, raw json.RawMessage) string {
	t.Helper()
	var env struct {
		OAuth struct {
			ConnectionID string `json:"connection_id"`
			RefreshToken string `json:"refresh_token"`
		} `json:"oauth"`
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &env); err != nil {
			t.Fatalf("credentials %s: %v", raw, err)
		}
	}
	if env.OAuth.RefreshToken != "" {
		t.Fatalf("stored credentials embed a refresh token: %s", raw)
	}
	return env.OAuth.ConnectionID
}

// The file names its connection by name: the converge renders it from the
// reference in the stored credentials, or from the name a file gave a
// pipeline the workspace has no connection for.
func TestPipelineMirror_RendersTheConnectionByName(t *testing.T) {
	ctx := context.Background()
	attached := sheetsPipeline()
	pending := sheetsPipeline()
	pending.ID, pending.Name, pending.DltName, pending.DisplayName = "5b1c7d2e-1f3a-4c6b-8e9d-0a1b2c3d4e5f", "forecast", "pipeline_forecast", "Forecast"
	pending.UnresolvedConnection = "finance@example.com"
	plain := importPipeline()
	attached.ConnectionID = "c1" // the list's connection_id column

	repo := newFakeMirrorRepo(nil)
	m := withAge(mirrorFor(boxCustomer(), repo, []workspace.Pipeline{attached, pending, plain}), testRecipient(t),
		fakeCredReader{attached.ID: json.RawMessage(`{"oauth":{"connection_id":"c1"}}`)}, &fakeRenderStore{})
	m.Connections = connectionList{googleConn("c1", "me@example.com")}
	if err := m.SyncCustomer(ctx, "acme", nil); err != nil {
		t.Fatal(err)
	}

	for path, want := range map[string]string{
		"pipelines/budget.yaml":   "\nconnection: me@example.com\n",
		"pipelines/forecast.yaml": "\nconnection: finance@example.com\n",
	} {
		if !strings.Contains(repo.files[path], want) {
			t.Errorf("%s has no %q:\n%s", path, strings.TrimSpace(want), repo.files[path])
		}
	}
	if strings.Contains(repo.files["pipelines/orders.yaml"], "connection:") {
		t.Errorf("a pipeline without a connection has a connection line:\n%s", repo.files["pipelines/orders.yaml"])
	}
	for path, content := range repo.files {
		if strings.Contains(content, "c1") && strings.HasSuffix(path, ".yaml") {
			t.Errorf("%s carries the connection's id:\n%s", path, content)
		}
	}
}

func TestPipelineMirror_ImportsTheConnectionByName(t *testing.T) {
	ctx := context.Background()
	importOne := func(t *testing.T, content string, withAgeFile bool, conns connectionList) ([]workspace.Pipeline, *fakeNotifier) {
		t.Helper()
		files := map[string]string{"pipelines/budget.yaml": content}
		if withAgeFile {
			files["pipelines/budget.credentials.age"] = "-----BEGIN AGE ENCRYPTED FILE-----\nx\n-----END AGE ENCRYPTED FILE-----\n"
		}
		repo := newFakeMirrorRepo(files)
		imp := &fakeImporter{}
		m, _ := boxMirror(repo, nil, imp)
		m.Connections = conns
		notifier := &fakeNotifier{}
		m.Notifications = notifier
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		return imp.imported, notifier
	}

	t.Run("a connection the workspace has is attached", func(t *testing.T) {
		got, _ := importOne(t, sheetsFileWith("me@example.com"), false, connectionList{googleConn("c1", "me@example.com")})
		if len(got) != 1 || connectionRef(t, got[0].SourceCredentials) != "c1" || got[0].UnresolvedConnection != "" {
			t.Fatalf("imported = %+v, want the connection c1 attached", got)
		}
	})
	t.Run("a connection it does not have: needs connection, runs from the .age file", func(t *testing.T) {
		got, notes := importOne(t, sheetsFileWith("me@example.com"), true, nil)
		if len(got) != 1 {
			t.Fatalf("imported = %+v, want the file taken", got)
		}
		p := got[0]
		if p.UnresolvedConnection != "me@example.com" || !p.CredentialsExternal || connectionRef(t, p.SourceCredentials) != "" {
			t.Fatalf("imported = %+v, want needs connection with box-owned credentials", p)
		}
		if len(notes.notes) != 1 || notes.notes[0].Title != "Pipeline needs a connection" {
			t.Fatalf("notes = %+v, want one needs-connection notification", notes.notes)
		}
	})
	t.Run("a source that uses no connection refuses the line", func(t *testing.T) {
		content := "connection: me@example.com\nsource_type: rest_api\n" +
			"source_config:\n  client: {base_url: https://example.com}\n  resources:\n    - {name: users, endpoint: {path: users}}\n" +
			"dataset_name: raw_orders\nenabled: true\n"
		got, notes := importOne(t, content, false, connectionList{googleConn("c1", "me@example.com")})
		if len(got) != 0 || len(notes.notes) != 1 || !strings.Contains(notes.notes[0].Body, "remove the line") {
			t.Fatalf("imported = %+v, notes = %+v; want a refusal", got, notes.notes)
		}
	})
}

func TestPipelineMirror_AdoptsAConnectionEdit(t *testing.T) {
	ctx := context.Background()
	const path = "pipelines/budget.yaml"
	notGoogle := googleConn("c5", "warehouse")
	notGoogle.Type = "postgres"
	conns := connectionList{googleConn("c1", "me@example.com"), googleConn("c2", "team@example.com"), notGoogle}
	setup := func(t *testing.T, pipe workspace.Pipeline) (*fakeMirrorRepo, *fakeNotifier, *workspace.PipelineMirror, *[]workspace.Pipeline, *fakeOwnershipStore) {
		t.Helper()
		repo := newFakeMirrorRepo(nil)
		notifier := &fakeNotifier{}
		m := withAge(mirrorFor(boxCustomer(), repo, []workspace.Pipeline{pipe}), testRecipient(t),
			fakeCredReader{pipe.ID: pipe.SourceCredentials}, &fakeRenderStore{})
		m.DefinitionRenders = newFakeDefRenderStore()
		m.Notifications = notifier
		own := newFakeOwnershipStore()
		m.Ownership = own
		// The render sees the connections; the attach of a pending one is
		// for the pass under test.
		m.Connections = conns
		if pipe.UnresolvedConnection != "" {
			m.Connections = nil
		}
		if err := m.SyncCustomer(ctx, "acme", nil); err != nil {
			t.Fatal(err)
		}
		m.Connections = conns
		var updated []workspace.Pipeline
		// The row as stored: UpdatePipeline writes the definition, the
		// ownership store the pending name and the external flag.
		row := pipe
		stored := func() workspace.Pipeline {
			c := row
			if name, ok := own.unresolved[c.ID]; ok {
				c.UnresolvedConnection = name
			}
			if ext, ok := own.external[c.ID]; ok {
				c.CredentialsExternal = ext
			}
			return c
		}
		m.Pipelines = &mockPipelineRepo{
			listPipelinesByCustomerFn: func(context.Context, string) ([]workspace.Pipeline, error) {
				listed := stored()
				// The list never selects the credentials; the store keeps
				// connection_id in step with them.
				listed.ConnectionID = workspace.CredentialConnectionRef(listed.SourceType, listed.SourceCredentials)
				listed.SourceCredentials = nil
				return []workspace.Pipeline{listed}, nil
			},
			getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
				c := stored()
				c.ConnectionID = workspace.CredentialConnectionRef(c.SourceType, c.SourceCredentials)
				return &c, nil
			},
			updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
				updated = append(updated, *p)
				row.SourceCredentials, row.Enabled, row.UpdatedAt = p.SourceCredentials, p.Enabled, p.UpdatedAt
				return nil
			},
		}
		m.PipelineCredentials = credsOf{&row}
		return repo, notifier, m, &updated, own
	}
	attached := func() workspace.Pipeline {
		p := sheetsPipeline()
		p.SourceCredentials = json.RawMessage(`{"oauth":{"connection_id":"c1"}}`)
		p.ConnectionID = "c1"
		return p
	}

	t.Run("another connection the workspace has is switched to", func(t *testing.T) {
		repo, _, m, updated, _ := setup(t, attached())
		repo.tamper(path, strings.Replace(repo.files[path], "connection: me@example.com", "connection: team@example.com", 1))
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 1 || connectionRef(t, (*updated)[0].SourceCredentials) != "c2" {
			t.Fatalf("updates = %+v, want the switch to c2", *updated)
		}
	})
	t.Run("one it does not have is refused", func(t *testing.T) {
		repo, notes, m, updated, _ := setup(t, attached())
		repo.tamper(path, strings.Replace(repo.files[path], "connection: me@example.com", "connection: nobody@example.com", 1))
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 0 || len(notes.notes) != 1 || !strings.Contains(notes.notes[0].Body, "put back connection: me@example.com") {
			t.Fatalf("updates = %+v, notes = %+v; want a refusal", *updated, notes.notes)
		}
	})
	t.Run("dropping the line of a pipeline that uses one is refused", func(t *testing.T) {
		repo, notes, m, updated, _ := setup(t, attached())
		repo.tamper(path, strings.Replace(repo.files[path], "connection: me@example.com\n", "", 1))
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 0 || len(notes.notes) != 1 || !strings.Contains(notes.notes[0].Body, "detach the connection in the Console") {
			t.Fatalf("updates = %+v, notes = %+v; want a refusal", *updated, notes.notes)
		}
	})
	t.Run("an edit that keeps the line keeps the connection", func(t *testing.T) {
		repo, _, m, updated, _ := setup(t, attached())
		repo.tamper(path, strings.Replace(repo.files[path], "enabled: true", "enabled: false", 1))
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 1 || (*updated)[0].Enabled || connectionRef(t, (*updated)[0].SourceCredentials) != "c1" {
			t.Fatalf("updates = %+v, want the edit with c1 kept", *updated)
		}
	})
	t.Run("a needs-connection pipeline is attached once the workspace has the connection", func(t *testing.T) {
		pipe := sheetsPipeline()
		pipe.UnresolvedConnection = "team@example.com"
		pipe.CredentialsExternal = true
		repo, _, m, updated, own := setup(t, pipe)
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 1 || connectionRef(t, (*updated)[0].SourceCredentials) != "c2" {
			t.Fatalf("updates = %+v, want c2 attached", *updated)
		}
		// The box's credential file gives way to the one rendered from the
		// connection, and the name is no longer pending.
		if name, ok := own.unresolved[pipe.ID]; !ok || name != "" {
			t.Errorf("unresolved = %q (set %v), want cleared", name, ok)
		}
		if own.external[pipe.ID] || len(own.dropped) != 1 {
			t.Errorf("external = %v, dropped = %v; want the credentials reclaimed", own.external[pipe.ID], own.dropped)
		}
		// Rendered at once, not at the next save: the box runs the new
		// connection's token from now on.
		if _, ok := repo.files["pipelines/budget.credentials.age"]; !ok {
			t.Errorf("no credential file rendered after the attach; files: %v", keysOf(repo.files))
		}
		if !strings.Contains(repo.files[path], "\nconnection: team@example.com\n") {
			t.Errorf("rendered file:\n%s", repo.files[path])
		}
	})
	t.Run("a pending connection that cannot be used is notified once", func(t *testing.T) {
		pipe := sheetsPipeline()
		pipe.UnresolvedConnection = "warehouse"
		pipe.CredentialsExternal = true
		_, notes, m, updated, _ := setup(t, pipe)
		for range 2 {
			if err := m.AdoptCustomer(ctx, "acme"); err != nil {
				t.Fatal(err)
			}
		}
		if len(*updated) != 0 {
			t.Fatalf("updates = %+v, want none", *updated)
		}
		if len(notes.notes) != 1 || notes.notes[0].Title != "Pipeline connection could not be used" || !strings.Contains(notes.notes[0].Body, "not a Google connection") {
			t.Fatalf("notes = %+v, want one refusal", notes.notes)
		}
	})
	t.Run("the sweep renders the credential file of a pipeline it attached", func(t *testing.T) {
		pipe := sheetsPipeline()
		pipe.UnresolvedConnection = "team@example.com"
		pipe.CredentialsExternal = true
		repo, _, m, updated, _ := setup(t, pipe)
		s := &workspace.AdoptSweeper{
			Workspaces: &slugLister{cancel: func() {}}, Mirror: m,
			Logger: slog.New(slog.DiscardHandler),
		}
		s.SweepOnce(ctx)
		if len(*updated) != 1 {
			t.Fatalf("updates = %+v, want the attach", *updated)
		}
		if _, ok := repo.files["pipelines/budget.credentials.age"]; !ok {
			t.Errorf("no credential file rendered after the attach; files: %v", keysOf(repo.files))
		}
	})
	t.Run("a reference to a deleted connection keeps the name the file waits for", func(t *testing.T) {
		pipe := sheetsPipeline()
		pipe.SourceCredentials = json.RawMessage(`{"oauth":{"connection_id":"c9"}}`)
		pipe.UnresolvedConnection = "finance@example.com"
		repo, _, _, _, _ := setup(t, pipe)
		if !strings.Contains(repo.files[path], "\nconnection: finance@example.com\n") {
			t.Fatalf("rendered file lost the line:\n%s", repo.files[path])
		}
	})
	t.Run("an edit adopted in the same pass wins over the pending attach", func(t *testing.T) {
		pipe := sheetsPipeline()
		pipe.UnresolvedConnection = "team@example.com"
		repo, _, m, updated, own := setup(t, pipe)
		// The pipeline waits for team@; the workspace now has it, and the
		// file was edited to name me@.
		repo.tamper(path, strings.Replace(repo.files[path], "connection: team@example.com", "connection: me@example.com", 1))
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 1 || connectionRef(t, (*updated)[0].SourceCredentials) != "c1" {
			t.Fatalf("updates = %+v, want only the edit's c1", *updated)
		}
		if own.unresolved[pipe.ID] != "" {
			t.Errorf("unresolved = %q, want cleared", own.unresolved[pipe.ID])
		}
	})
	t.Run("a connection without Drive access is refused for a gdrive source", func(t *testing.T) {
		pipe := attached()
		pipe.SourceType = "duckdb"
		pipe.SourceConfig = json.RawMessage(`{"extensions":["gdrive"],"tables":[{"name":"inv","query":"SELECT * FROM read_csv('gdrive://x')"}]}`)
		pipe.DatasetName = "raw_budget"
		pipe.SourceCredentials = json.RawMessage(`{"oauth":{"connection_id":"c1"}}`)
		conns := connectionList{googleConn("c1", "me@example.com"), googleConnScopes("c3", "noscope@example.com", "openid")}
		repo, notes, m, updated, _ := setup(t, pipe)
		m.Connections = conns
		repo.tamper(path, strings.Replace(repo.files[path], "connection: me@example.com", "connection: noscope@example.com", 1))
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 0 || len(notes.notes) != 1 || !strings.Contains(notes.notes[0].Body, "not authorized for Google Drive") {
			t.Fatalf("updates = %+v, notes = %+v; want a refusal", *updated, notes.notes)
		}
	})
	t.Run("a needs-connection pipeline waits while the connection is missing", func(t *testing.T) {
		pipe := sheetsPipeline()
		pipe.UnresolvedConnection = "finance@example.com"
		pipe.CredentialsExternal = true
		repo, _, m, updated, _ := setup(t, pipe)
		if !strings.Contains(repo.files[path], "\nconnection: finance@example.com\n") {
			t.Fatalf("rendered file lost the line:\n%s", repo.files[path])
		}
		if err := m.AdoptCustomer(ctx, "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 0 {
			t.Fatalf("updates = %+v, want none", *updated)
		}
	})
}

// Release B's first start: every file release A rendered (id:, name:) is the
// mirror's own, not an edit, so the startup converge rewrites it into the new
// shape and adopts nothing.
func TestPipelineMirror_ReleaseBRewritesReleaseAFiles(t *testing.T) {
	ctx := context.Background()
	pipe := sheetsPipeline()
	pipe.SourceCredentials = json.RawMessage(`{"oauth":{"connection_id":"c1"}}`)
	pipe.ConnectionID = "c1"
	const path = "pipelines/budget.yaml"
	releaseA := "# Rendered by the FairTier Console — a Console save overwrites this file.\n" +
		"id: " + string(pipe.ID) + "\nname: Budget\n" + strings.TrimPrefix(sheetsFileWith(""), "display_name: Budget\n")
	repo := newFakeMirrorRepo(map[string]string{path: releaseA})
	m := withAge(mirrorFor(boxCustomer(), repo, []workspace.Pipeline{pipe}), testRecipient(t),
		fakeCredReader{pipe.ID: pipe.SourceCredentials}, &fakeRenderStore{})
	renders := newFakeDefRenderStore()
	renders.rows[pipe.ID] = workspace.PipelineDefinitionRender{PipelineID: pipe.ID, Path: path, BlobSHA: repo.shas[path]}
	m.DefinitionRenders = renders
	m.Connections = connectionList{googleConn("c1", "me@example.com")}
	notifier := &fakeNotifier{}
	m.Notifications = notifier
	var updated []workspace.Pipeline
	m.Pipelines.(*mockPipelineRepo).updatePipelineFn = func(_ context.Context, p *workspace.Pipeline) error {
		updated = append(updated, *p)
		return nil
	}

	if err := m.SyncCustomer(ctx, "acme", nil); err != nil {
		t.Fatal(err)
	}

	got := repo.files[path]
	if strings.Contains(got, "\nid:") || strings.Contains(got, "\nname:") ||
		!strings.Contains(got, "\ndisplay_name: Budget\n") || !strings.Contains(got, "\nconnection: me@example.com\n") {
		t.Fatalf("file not rewritten into release B's shape:\n%s", got)
	}
	if len(updated) != 0 || len(notifier.notes) != 0 {
		t.Fatalf("updates = %+v, notes = %+v; the mirror's own file is no edit", updated, notifier.notes)
	}
	if renders.rows[pipe.ID].BlobSHA != repo.shas[path] {
		t.Fatalf("render row %+v not at the rewritten file's sha %s", renders.rows[pipe.ID], repo.shas[path])
	}
}

// credsOf reads the stored credentials of the one row the test keeps.
type credsOf struct{ p *workspace.Pipeline }

func (c credsOf) ListPipelineCredentialsByCustomer(context.Context, string) (map[workspace.PipelineID]json.RawMessage, error) {
	return map[workspace.PipelineID]json.RawMessage{c.p.ID: c.p.SourceCredentials}, nil
}
