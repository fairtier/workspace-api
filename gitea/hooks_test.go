package gitea

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

func hookServer(t *testing.T, h http.HandlerFunc) *Client {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return &Client{BaseURL: srv.URL, Username: "workspace-api", Token: "t"}
}

// The webhook calls say what Gitea needs: a JSON push hook for every branch
// with its secret on create, and no secret on an edit (Gitea's edit does not
// change one).
func TestHooks_CreateEditDeleteList(t *testing.T) {
	var bodies []map[string]any
	var calls []string
	c := hookServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, r.Method+" "+r.URL.Path)
		if b, _ := io.ReadAll(r.Body); len(b) > 0 {
			var m map[string]any
			if err := json.Unmarshal(b, &m); err != nil {
				t.Errorf("body: %v", err)
			}
			bodies = append(bodies, m)
		}
		switch {
		case r.Method == http.MethodPost:
			_, _ = w.Write([]byte(`{"id":12,"type":"gitea","config":{"url":"u","content_type":"json"},"events":["push"],"active":true}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/repos/fairtier-admin/rill/hooks":
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodGet && r.URL.Query().Get("page") != "1":
			_, _ = w.Write([]byte(`[]`))
		case r.Method == http.MethodGet:
			_, _ = w.Write([]byte(`[{"id":12,"type":"gitea","config":{"url":"u","content_type":"json"},"events":["push"],"active":false}]`))
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNotFound)
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	})
	ctx := context.Background()
	id, err := c.CreatePushHook(ctx, "transformations", "u", "s")
	if err != nil || id != 12 {
		t.Fatalf("create: %d %v", id, err)
	}
	if err := c.ActivatePushHook(ctx, "transformations", 12, "u"); err != nil {
		t.Fatal(err)
	}
	hooks, err := c.ListHooks(ctx, "transformations")
	if err != nil || len(hooks) != 1 || hooks[0].ID != 12 || hooks[0].URL != "u" || hooks[0].Active || hooks[0].ContentType != "json" {
		t.Fatalf("list: %+v %v", hooks, err)
	}
	if _, err := c.ListHooks(ctx, "rill"); !errors.Is(err, workspace.ErrGitRepoNotFound) {
		t.Errorf("a missing repository: %v", err)
	}
	if err := c.DeleteHook(ctx, "transformations", 12); err != nil {
		t.Errorf("deleting a hook already gone: %v", err)
	}
	want := []string{
		"POST /api/v1/repos/fairtier-admin/transformations/hooks",
		"PATCH /api/v1/repos/fairtier-admin/transformations/hooks/12",
		"GET /api/v1/repos/fairtier-admin/transformations/hooks",
		"GET /api/v1/repos/fairtier-admin/transformations/hooks",
		"GET /api/v1/repos/fairtier-admin/rill/hooks",
		"DELETE /api/v1/repos/fairtier-admin/transformations/hooks/12",
	}
	if !slices.Equal(calls, want) {
		t.Errorf("calls = %v", calls)
	}
	create, edit := bodies[0], bodies[1]
	cfg := create["config"].(map[string]any)
	if cfg["secret"] != "s" || cfg["content_type"] != "json" || cfg["url"] != "u" || create["branch_filter"] != "*" || create["active"] != true || create["type"] != "gitea" {
		t.Errorf("create body = %v", create)
	}
	if _, ok := edit["config"].(map[string]any)["secret"]; ok || edit["active"] != true {
		t.Errorf("edit body = %v", edit)
	}
}

// A range is asked as sha and not; a new ref's (no base) as sha alone.
func TestListCommitRange(t *testing.T) {
	var queries []string
	c := hookServer(t, func(w http.ResponseWriter, r *http.Request) {
		queries = append(queries, r.URL.RawQuery)
		w.Header().Set("Link", `<x?page=2>; rel="next"`)
		_, _ = w.Write([]byte(`[{"sha":"b"},{"sha":"a"}]`))
	})
	shas, more, err := c.ListCommitRange(context.Background(), "transformations", "head", "base", 1, 50)
	if err != nil || !slices.Equal(shas, []string{"b", "a"}) || !more {
		t.Fatalf("%v %v %v", shas, more, err)
	}
	if _, _, err := c.ListCommitRange(context.Background(), "transformations", "head", "", 2, 50); err != nil {
		t.Fatal(err)
	}
	if queries[0] != "files=false&limit=50&not=base&page=1&sha=head&stat=false&verification=false" ||
		queries[1] != "files=false&limit=50&page=2&sha=head&stat=false&verification=false" {
		t.Errorf("queries = %v", queries)
	}
}

// A feed entry of a push gives its account, its range from the compare URL
// and the commits it lists, head first.
func TestListRepoActivity(t *testing.T) {
	c := hookServer(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/repos/fairtier-admin/transformations/activities/feeds" || r.URL.Query().Get("page") != "2" {
			t.Errorf("asked %s", r.URL)
		}
		_, _ = w.Write([]byte(`[
		 {"op_type":"commit_repo","ref_name":"refs/heads/main","act_user":{"id":4,"login":"alice"},
		  "content":"{\"Commits\":[{\"Sha1\":\"c7\"},{\"Sha1\":\"c6\"}],\"HeadCommit\":{\"Sha1\":\"c7\"},\"CompareURL\":\"fairtier-admin/transformations/compare/b0...c7\",\"Len\":7}"},
		 {"op_type":"create_repo","act_user":{"id":2,"login":"fairtier-admin"},"content":""},
		 {"op_type":"commit_repo","ref_name":"refs/heads/x","content":"not json"}]`))
	})
	acts, err := c.ListRepoActivity(context.Background(), "transformations", 2, 50)
	if err != nil || len(acts) != 3 {
		t.Fatalf("%+v %v", acts, err)
	}
	if a := acts[0]; a.ActorLogin != "alice" || a.ActorID != 4 || a.Before != "b0" || a.After != "c7" || !slices.Equal(a.Commits, []string{"c7", "c6"}) || a.RefName != "refs/heads/main" {
		t.Errorf("push entry = %+v", a)
	}
	if a := acts[2]; a.ActorLogin != "" || a.Before != "" || len(a.Commits) != 0 {
		t.Errorf("an unreadable entry = %+v", a)
	}
}

// A commit Gitea answers with 404 does not exist; any other failure is an
// error.
func TestCommitExists(t *testing.T) {
	var paths []string
	c := hookServer(t, func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		switch {
		case strings.HasSuffix(r.URL.Path, "/have"):
			_, _ = w.Write([]byte(`{"sha":"have"}`))
		case strings.HasSuffix(r.URL.Path, "/gone"):
			http.NotFound(w, r)
		default:
			http.Error(w, "boom", http.StatusInternalServerError)
		}
	})
	ctx := context.Background()
	if ok, err := c.CommitExists(ctx, "transformations", "have"); !ok || err != nil {
		t.Errorf("have: %v %v", ok, err)
	}
	if ok, err := c.CommitExists(ctx, "transformations", "gone"); ok || err != nil {
		t.Errorf("gone: %v %v, want false and no error", ok, err)
	}
	if _, err := c.CommitExists(ctx, "transformations", "fail"); err == nil {
		t.Error("a server error was no error")
	}
	if paths[0] != "/api/v1/repos/"+Owner+"/transformations/git/commits/have" {
		t.Errorf("path = %s", paths[0])
	}
}
