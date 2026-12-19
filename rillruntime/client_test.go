package rillruntime

import (
	"context"
	"crypto/sha1" //nolint:gosec // git's object id
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// The fixtures are real answers from rilldata/rill:v0.92.2 (`rill start`) on
// a copy of demo/rill with a local DuckDB model; testdata/record.py made them.
// Each file holds one moment: "all" (GET /resources), "parser" (the
// ProjectParser kind filter), "path:<p>" (the path filter) and "file:<p>"
// (GET /files/entry, with its HTTP status).
const fixtureDir = "testdata/v0.92.2"

type fixture map[string]json.RawMessage

func loadFixture(t *testing.T, name string) fixture {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(fixtureDir, name+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var f fixture
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	return f
}

// serve answers the recorded requests and 404s anything not recorded.
func serve(t *testing.T, f fixture) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Errorf("Rill Developer must be asked without an Authorization header")
		}
		q := r.URL.Query()
		var key string
		switch {
		case r.URL.Path == "/v1/instances/default/resources" && q.Get("path") != "":
			key = "path:" + q.Get("path")
		case r.URL.Path == "/v1/instances/default/resources" && q.Get("kind") != "":
			key = "parser"
		case r.URL.Path == "/v1/instances/default/resources":
			key = "all"
		case r.URL.Path == "/v1/instances/default/files/entry":
			var rec struct {
				Status int             `json:"status"`
				Body   json.RawMessage `json:"body"`
			}
			raw, ok := f["file:"+q.Get("path")]
			if !ok {
				http.NotFound(w, r)
				return
			}
			_ = json.Unmarshal(raw, &rec)
			w.WriteHeader(rec.Status)
			_, _ = w.Write(rec.Body)
			return
		}
		raw, ok := f[key]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(raw)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func byName(st workspace.RillProjectState, kind, name string) *workspace.RillResource {
	for i := range st.Resources {
		if st.Resources[i].Name == (workspace.RillResourceName{Kind: kind, Name: name}) {
			return &st.Resources[i]
		}
	}
	return nil
}

const (
	kindMV        = "rill.runtime.v1.MetricsView"
	kindExplore   = "rill.runtime.v1.Explore"
	kindCanvas    = "rill.runtime.v1.Canvas"
	kindComponent = "rill.runtime.v1.Component"
	mvPath        = "metrics/taxi_pulse.yaml"
)

func TestProjectState_Baseline(t *testing.T) {
	st, err := New(serve(t, loadFixture(t, "baseline")).URL).ProjectState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if st.Initializing || len(st.ParseErrors) != 0 || st.ParserUpdatedOn.IsZero() {
		t.Fatalf("unexpected parser state: %+v", st)
	}
	if byName(st, "rill.runtime.v1.ProjectParser", "parser") != nil {
		t.Fatal("the project parser must not be listed among the resources")
	}
	mv := byName(st, kindMV, "taxi_pulse")
	if mv == nil || mv.Status != workspace.RillReconcileIdle || mv.Version != 2 || mv.ReconcileError != "" {
		t.Fatalf("metrics view: %+v", mv)
	}
	if !slices.Equal(mv.Paths, []string{mvPath}) {
		t.Fatalf("paths are repo-relative: %v", mv.Paths)
	}
	if !slices.Contains(mv.Refs, workspace.RillResourceName{Kind: "rill.runtime.v1.Model", Name: "daily_zone"}) {
		t.Fatalf("refs: %v", mv.Refs)
	}
}

func TestProjectState_Initializing(t *testing.T) {
	st, err := New(serve(t, loadFixture(t, "initializing")).URL).ProjectState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !st.Initializing {
		t.Fatal("want initializing")
	}
}

func TestProjectState_BadColumn(t *testing.T) {
	st, err := New(serve(t, loadFixture(t, "bad_column")).URL).ProjectState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	mv := byName(st, kindMV, "taxi_pulse")
	if mv == nil || !strings.Contains(mv.ReconcileError, `column "pickup_zonee" not found`) {
		t.Fatalf("metrics view error: %+v", mv)
	}
	ex := byName(st, kindExplore, "taxi_pulse")
	if ex == nil || !strings.HasPrefix(ex.ReconcileError, "dependency error") {
		t.Fatalf("explore error: %+v", ex)
	}
}

func TestProjectState_ParseErrorDeletesResource(t *testing.T) {
	st, err := New(serve(t, loadFixture(t, "parse_error")).URL).ProjectState(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if byName(st, kindMV, "taxi_pulse") != nil {
		t.Fatal("a parse error removes the file's resources")
	}
	want := workspace.RillParseError{Path: mvPath, Line: 24, Message: "yaml: line 24: did not find expected ',' or ']'"}
	if len(st.ParseErrors) != 1 || st.ParseErrors[0] != want {
		t.Fatalf("parse errors: %+v", st.ParseErrors)
	}
}

func TestResourcesAt(t *testing.T) {
	c := New(serve(t, loadFixture(t, "canvas_good")).URL)
	names, err := c.ResourcesAt(context.Background(), "dashboards/pulse_canvas.yaml")
	if err != nil {
		t.Fatal(err)
	}
	want := []workspace.RillResourceName{{Kind: kindCanvas, Name: "pulse_canvas"}, {Kind: kindComponent, Name: "pulse_canvas--component-0-0"}}
	if !slices.Equal(names, want) {
		t.Fatalf("got %v", names)
	}
}

func TestGetFile(t *testing.T) {
	c := New(serve(t, loadFixture(t, "good_save")).URL)
	f, err := c.GetFile(context.Background(), mvPath)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(f.Blob, "title: NYC Taxi Pulse (edited)") || f.UpdatedOn.IsZero() {
		t.Fatalf("got %+v", f)
	}
}

func TestGetFile_Missing(t *testing.T) {
	c := New(serve(t, loadFixture(t, "missing_file")).URL)
	_, err := c.GetFile(context.Background(), "metrics/not_there.yaml")
	if !errors.Is(err, workspace.ErrRillFileMissing) {
		t.Fatalf("want ErrRillFileMissing, got %v", err)
	}
}

func TestUnreachable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	if _, err := New(url).ProjectState(context.Background()); err == nil {
		t.Fatal("want an error from a closed port")
	}
}

func TestSyncStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/debug/sync-status" || r.Header.Get("Authorization") != "Bearer tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"state":"dirty","head":"abc","remoteHead":"def","lastError":""}`))
	}))
	defer srv.Close()
	st, err := (&SyncStatusClient{}).SyncStatus(context.Background(), srv.URL, "tok")
	if err != nil {
		t.Fatal(err)
	}
	if st.State != "dirty" || st.Head != "abc" || st.RemoteHead != "def" {
		t.Fatalf("got %+v", st)
	}
	if _, err := (&SyncStatusClient{}).SyncStatus(context.Background(), srv.URL, "wrong"); err == nil {
		t.Fatal("want an error on 401")
	}
}

// --- the status check end to end over the recorded answers ---

type oneWorkspace struct{}

func (oneWorkspace) GetWorkspace(context.Context, string) (*workspace.Workspace, error) {
	return &workspace.Workspace{Slug: "acme", OnVM: true, RillEnabled: true}, nil
}

func (oneWorkspace) GetWorkspaceByUser(context.Context, core.UserID) (*workspace.Workspace, error) {
	return &workspace.Workspace{Slug: "acme", OnVM: true, RillEnabled: true}, nil
}

func blobID(content string) string {
	h := sha1.New() //nolint:gosec // git's object id
	fmt.Fprintf(h, "blob %d\x00", len(content))
	h.Write([]byte(content))
	return hex.EncodeToString(h.Sum(nil))
}

// recordedBlob is the file's content as Rill had it in a fixture.
func recordedBlob(t *testing.T, f fixture, path string) string {
	t.Helper()
	var rec struct {
		Body struct {
			Blob string `json:"blob"`
		} `json:"body"`
	}
	if err := json.Unmarshal(f["file:/"+path], &rec); err != nil {
		t.Fatal(err)
	}
	return rec.Body.Blob
}

// check runs the status check against a fixture, a few seconds after it was
// recorded, with a clock that advances on every sleep. before, when set, is
// the fixture the save was made over: the pre-write lookup reads it.
func check(t *testing.T, name, path, before string) workspace.FileChangeStatus {
	t.Helper()
	f := loadFixture(t, name)
	srv := serve(t, f)
	sha := blobID(recordedBlob(t, f, path))
	now := time.Date(2026, 12, 18, 23, 45, 0, 0, time.UTC)
	svc := &workspace.DashboardService{
		Workspaces: oneWorkspace{},
		EditorURL:  srv.URL,
		NewRuntime: New,
		Now:        func() time.Time { return now },
		Sleep: func(_ context.Context, d time.Duration) error {
			now = now.Add(d)
			return nil
		},
	}
	if before != "" {
		svc.EditorURL = serve(t, loadFixture(t, before)).URL
		after := svc.BeforeRepoWrite(context.Background(), "rill", path)
		if after == nil {
			t.Fatal("the pre-write lookup failed")
		}
		after(sha)
		svc.EditorURL = srv.URL
	}
	st, err := svc.GetChangeStatus(context.Background(), "u1", workspace.ChangeRequest{
		Files: []workspace.ChangedFile{{Path: path, SHA: sha}},
		Wait:  5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	return st.Files[0]
}

func TestStatus_GoodSave(t *testing.T) {
	fs := check(t, "good_save", mvPath, "")
	if fs.State != workspace.ChangeLoaded || len(fs.Problems) != 0 {
		t.Fatalf("got %+v", fs)
	}
}

func TestStatus_BadColumn(t *testing.T) {
	fs := check(t, "bad_column", mvPath, "")
	if fs.State != workspace.ChangeRejected {
		t.Fatalf("got %+v", fs)
	}
	if fs.Problems[0].ResourceName != "taxi_pulse" || fs.Problems[0].ResourceKind != kindMV ||
		!strings.Contains(fs.Problems[0].Message, "pickup_zonee") {
		t.Fatalf("first problem must be the metrics view's own error: %+v", fs.Problems)
	}
	if !hasAffected(fs, kindExplore, "taxi_pulse", workspace.ChangeRejected, false) {
		t.Fatalf("the explore that depends on it must be listed as affected: %+v", fs.Affected)
	}
}

func TestStatus_ParseError(t *testing.T) {
	fs := check(t, "parse_error", mvPath, "baseline")
	if fs.State != workspace.ChangeRejected {
		t.Fatalf("got %+v", fs)
	}
	if fs.Problems[0].Line != 24 || fs.Problems[0].Path != mvPath {
		t.Fatalf("parse error with its line: %+v", fs.Problems)
	}
	if !hasAffected(fs, kindMV, "taxi_pulse", workspace.ChangeNotLoaded, true) ||
		!hasAffected(fs, kindExplore, "taxi_pulse", workspace.ChangeRejected, false) {
		t.Fatalf("the deleted metrics view and its explore: %+v", fs.Affected)
	}
}

func TestStatus_CanvasOnBrokenMetricsView(t *testing.T) {
	fs := check(t, "canvas_broken_mv", mvPath, "")
	if fs.State != workspace.ChangeRejected {
		t.Fatalf("got %+v", fs)
	}
	// canvas → component → metrics view: two hops.
	if !hasAffected(fs, kindComponent, "pulse_canvas--component-0-0", workspace.ChangeRejected, false) ||
		!hasAffected(fs, kindCanvas, "pulse_canvas", workspace.ChangeRejected, false) {
		t.Fatalf("transitive dependents: %+v", fs.Affected)
	}
}

func TestStatus_CanvasGood(t *testing.T) {
	fs := check(t, "canvas_good", "dashboards/pulse_canvas.yaml", "")
	if fs.State != workspace.ChangeLoaded {
		t.Fatalf("got %+v", fs)
	}
	if !hasAffected(fs, kindComponent, "pulse_canvas--component-0-0", workspace.ChangeLoaded, true) {
		t.Fatalf("inline components live under the canvas path: %+v", fs.Affected)
	}
}

func TestStatus_IgnoredPath(t *testing.T) {
	fs := check(t, "ignored_path", "notes/scratch.yaml", "")
	if fs.State != workspace.ChangeNotLoaded {
		t.Fatalf("got %+v", fs)
	}
}

func TestStatus_SkillIsLoaded(t *testing.T) {
	fs := check(t, "skill", "skills/taxi/SKILL.md", "")
	if fs.State != workspace.ChangeLoaded {
		t.Fatalf("Rill parses skills/<name>/SKILL.md; got %+v", fs)
	}
}

func hasAffected(fs workspace.FileChangeStatus, kind, name string, state workspace.ChangeState, own bool) bool {
	return slices.ContainsFunc(fs.Affected, func(a workspace.AffectedResource) bool {
		return a.Name == workspace.RillResourceName{Kind: kind, Name: name} && a.State == state && a.Own == own
	})
}
