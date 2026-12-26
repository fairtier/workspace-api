package gitea

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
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

// PullRequestFor reads every page Gitea's Link header names, whatever page
// size Gitea chose (MAX_RESPONSE_ITEMS caps the limit asked for without
// saying so), and counts only a pull request from this repository's branch
// into its default branch.
func TestClient_PullRequestFor(t *testing.T) {
	pr := func(n int, state, head, base string, headRepo int) map[string]any {
		return map[string]any{
			"number": n, "state": state, "html_url": fmt.Sprintf("u%d", n),
			"head": map[string]any{"ref": head, "repo_id": headRepo},
			"base": map[string]any{"ref": base, "repo_id": 1},
		}
	}
	// Three a page, newest first, as a Gitea with MAX_RESPONSE_ITEMS=3
	// answers limit=50.
	pages := [][]map[string]any{
		{pr(9, "open", "proposal/x", "dev", 1), pr(8, "open", "proposal/fork", "main", 2), pr(7, "closed", "other", "main", 1)},
		{pr(6, "closed", "proposal/old", "main", 1), pr(5, "closed", "proposal/x", "main", 1), pr(4, "closed", "other", "main", 1)},
		{pr(3, "open", "proposal/live", "main", 1), pr(2, "closed", "proposal/old", "main", 1), pr(1, "open", "proposal/fork", "dev", 1)},
	}
	noLink := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/repos/fairtier-admin/rill" {
			_, _ = w.Write([]byte(`{"default_branch":"main"}`))
			return
		}
		if r.URL.Path != "/api/v1/repos/fairtier-admin/rill/pulls" || r.URL.Query().Get("state") != "all" {
			t.Errorf("request %s", r.URL)
		}
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		switch {
		case noLink:
		case page < len(pages):
			w.Header().Set("Link", fmt.Sprintf(`<http://elsewhere.test/pulls?page=%d>; rel="next",<http://elsewhere.test/pulls?page=%d>; rel="last"`, page+1, len(pages)))
		case page == len(pages):
			// Gitea's last page names first and prev only.
			w.Header().Set("Link", fmt.Sprintf(`<http://elsewhere.test/pulls?page=1>; rel="first",<http://elsewhere.test/pulls?page=%d>; rel="prev"`, page-1))
		default:
			t.Errorf("page %d read past the last page", page)
		}
		out := []map[string]any{}
		if page >= 1 && page <= len(pages) {
			out = pages[page-1]
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	defer srv.Close()
	c := testClient(srv)
	ctx := context.Background()

	check := func(branch string, want int64, open bool) {
		t.Helper()
		got, err := c.PullRequestFor(ctx, "rill", branch)
		switch {
		case err != nil:
			t.Errorf("%s: %v", branch, err)
		case want == 0 && got != nil:
			t.Errorf("%s = %+v, want none", branch, got)
		case want != 0 && (got == nil || got.Number != want || got.Open != open || got.URL != fmt.Sprintf("u%d", want)):
			t.Errorf("%s = %+v, want #%d open=%v", branch, got, want, open)
		}
	}
	check("proposal/old", 6, false)
	check("proposal/live", 3, true) // on the last page
	check("proposal/x", 5, false)   // the open #9 goes into dev
	check("proposal/fork", 0, false)
	check("proposal/none", 0, false)

	// No Link header at all: read on until an empty page.
	noLink = true
	check("proposal/live", 3, true)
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
