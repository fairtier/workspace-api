package gitea

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

var _ workspace.RepoBranchClient = (*Client)(nil)

// A proposal's write names its branch: new_branch the first time (from the
// default branch), branch after; a write to the default branch names
// neither.
func TestClient_PutContentsOnBranch(t *testing.T) {
	var bodies []putContentsRequest
	var methods []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/repos/fairtier-admin/rill/contents/models/m.sql" {
			t.Errorf("path %s", r.URL.Path)
		}
		var b putContentsRequest
		_ = json.NewDecoder(r.Body).Decode(&b)
		bodies = append(bodies, b)
		methods = append(methods, r.Method)
		_, _ = w.Write([]byte(`{"content":{"sha":"blob"},"commit":{"sha":"c1"}}`))
	}))
	defer srv.Close()
	c := testClient(srv)
	ctx := context.Background()

	if _, err := c.PutContentsOnBranch(ctx, "rill", "models/m.sql", "x", "", "m", nil, "proposal/a", true); err != nil {
		t.Fatal(err)
	}
	res, err := c.PutContentsOnBranch(ctx, "rill", "models/m.sql", "y", "blob", "m", nil, "proposal/a", false)
	if err != nil || res.SHA != "blob" || res.CommitSHA != "c1" {
		t.Fatalf("second write = %+v, %v", res, err)
	}
	if _, err := c.PutContentsCommit(ctx, "rill", "models/m.sql", "z", "blob", "m", nil); err != nil {
		t.Fatal(err)
	}
	want := []struct{ method, branch, newBranch string }{
		{http.MethodPost, "", "proposal/a"},
		{http.MethodPut, "proposal/a", ""},
		{http.MethodPut, "", ""},
	}
	for i, w := range want {
		if methods[i] != w.method || bodies[i].Branch != w.branch || bodies[i].NewBranch != w.newBranch {
			t.Errorf("write %d: %s branch %q new_branch %q, want %+v", i, methods[i], bodies[i].Branch, bodies[i].NewBranch, w)
		}
	}
}

// A branch is looked up by its own route, slash and all; a 404 is "no such
// branch", and its tree is read from the commit it points at.
func TestClient_BranchExistsAndTree(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/fairtier-admin/rill/branches/proposal/a":
			_, _ = w.Write([]byte(`{"name":"proposal/a","commit":{"id":"c0ffee"}}`))
		case "/api/v1/repos/fairtier-admin/rill/git/trees/c0ffee":
			_, _ = w.Write([]byte(`{"tree":[{"path":"models/m.sql","type":"blob","sha":"b1"}]}`))
		default:
			http.Error(w, `{"message":"not found"}`, http.StatusNotFound)
		}
	}))
	defer srv.Close()
	c := testClient(srv)
	ctx := context.Background()

	if ok, err := c.BranchExists(ctx, "rill", "proposal/a"); !ok || err != nil {
		t.Errorf("existing branch: %v, %v", ok, err)
	}
	if ok, err := c.BranchExists(ctx, "rill", "proposal/b"); ok || err != nil {
		t.Errorf("missing branch: %v, %v", ok, err)
	}
	entries, err := c.ListTreeAt(ctx, "rill", "proposal/a")
	if err != nil || len(entries) != 1 || entries[0].Path != "models/m.sql" {
		t.Errorf("tree = %v, %v", entries, err)
	}
	if _, err := c.ListTreeAt(ctx, "rill", "proposal/b"); !errors.Is(err, workspace.ErrRepoFileNotFound) {
		t.Errorf("tree of a missing branch: err = %v", err)
	}
}

// The pull request of a branch: an open one wins over the newest closed
// one, pages are read to the end, and none is nil.
func TestClient_PullRequestFor(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/repos/fairtier-admin/rill/pulls" || r.URL.Query().Get("state") != "all" {
			t.Errorf("request %s", r.URL)
		}
		switch r.URL.Query().Get("page") {
		case "1":
			prs := make([]map[string]any, 50)
			for i := range prs {
				prs[i] = map[string]any{"number": 100 - i, "state": "closed", "head": map[string]any{"ref": "other"}}
			}
			prs[3] = map[string]any{"number": 97, "state": "closed", "html_url": "u97", "head": map[string]any{"ref": "proposal/old"}}
			_ = json.NewEncoder(w).Encode(prs)
		default:
			_, _ = w.Write([]byte(`[{"number":12,"state":"closed","head":{"ref":"proposal/old"}},{"number":7,"state":"open","html_url":"u7","head":{"ref":"proposal/live"}}]`))
		}
	}))
	defer srv.Close()
	c := testClient(srv)
	ctx := context.Background()

	if pr, err := c.PullRequestFor(ctx, "rill", "proposal/old"); err != nil || pr == nil || pr.Number != 97 || pr.Open || pr.URL != "u97" {
		t.Errorf("closed = %+v, %v", pr, err)
	}
	if pr, err := c.PullRequestFor(ctx, "rill", "proposal/live"); err != nil || pr == nil || pr.Number != 7 || !pr.Open {
		t.Errorf("open = %+v, %v", pr, err)
	}
	if pr, err := c.PullRequestFor(ctx, "rill", "proposal/none"); err != nil || pr != nil {
		t.Errorf("none = %+v, %v", pr, err)
	}
}

// A pull request goes into the repository's default branch; one that
// exists already is a conflict.
func TestClient_OpenPullRequest(t *testing.T) {
	var got createPullRequest
	exists := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/fairtier-admin/transformations":
			_, _ = w.Write([]byte(`{"default_branch":"main"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/repos/fairtier-admin/transformations/pulls":
			if exists {
				http.Error(w, `{"message":"pull request already exists"}`, http.StatusConflict)
				return
			}
			_ = json.NewDecoder(r.Body).Decode(&got)
			_, _ = w.Write([]byte(`{"number":3,"state":"open","html_url":"https://git.example.test/pulls/3"}`))
		default:
			t.Errorf("request %s %s", r.Method, r.URL)
		}
	}))
	defer srv.Close()
	c := testClient(srv)

	pr, err := c.OpenPullRequest(context.Background(), "transformations", "proposal/a", "Proposal a: m", "body")
	if err != nil || pr.Number != 3 || !pr.Open || !strings.HasSuffix(pr.URL, "/3") {
		t.Fatalf("pr = %+v, %v", pr, err)
	}
	if got.Base != "main" || got.Head != "proposal/a" || got.Title != "Proposal a: m" {
		t.Errorf("request = %+v", got)
	}
	exists = true
	if _, err := c.OpenPullRequest(context.Background(), "transformations", "proposal/a", "t", "b"); !errors.Is(err, workspace.ErrRepoFileChanged) {
		t.Errorf("duplicate: err = %v", err)
	}
}
