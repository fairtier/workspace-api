package lakekeeper

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	"github.com/fairtier/workspace-api/core"
)

// The answers below are shaped like Lakekeeper 0.12's, as recorded against a
// local server with the OpenFGA authorizer.

func serve(t *testing.T, h http.HandlerFunc) string {
	t.Helper()
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	return s.URL
}

func TestEnsureRole(t *testing.T) {
	ctx := context.Background()

	t.Run("finds an existing role without case, across pages", func(t *testing.T) {
		pages := 0
		url := serve(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != "/management/v1/role" {
				t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			}
			if r.Header.Get("x-project-id") != defaultProjectID || r.Header.Get("Authorization") != "Bearer tok" {
				t.Errorf("headers = %v", r.Header)
			}
			pages++
			if r.URL.Query().Get("pageToken") == "" {
				_, _ = io.WriteString(w, `{"roles":[{"id":"r-other","name":"readers"}],"next-page-token":"p2"}`)
				return
			}
			_, _ = io.WriteString(w, `{"roles":[{"id":"r-1","name":"Transformations"}],"next-page-token":"p3"}`)
		})
		id, err := (&Client{}).EnsureRole(ctx, url, "tok", "transformations", "d")
		if err != nil || id != "r-1" || pages != 2 {
			t.Fatalf("EnsureRole = %q, %v after %d pages", id, err, pages)
		}
	})

	t.Run("creates a missing role, and reads it back after a 409", func(t *testing.T) {
		created := false
		url := serve(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.Method {
			case http.MethodGet:
				if created {
					_, _ = io.WriteString(w, `{"roles":[{"id":"r-9","name":"transformations"}]}`)
					return
				}
				_, _ = io.WriteString(w, `{"roles":[],"next-page-token":"x"}`)
			case http.MethodPost:
				var body map[string]string
				_ = json.NewDecoder(r.Body).Decode(&body)
				if body["name"] != "transformations" {
					t.Errorf("body = %v", body)
				}
				created = true // someone else won the race
				w.WriteHeader(http.StatusConflict)
				_, _ = io.WriteString(w, `{"error":{"type":"RoleNameAlreadyExists","code":409}}`)
			}
		})
		id, err := (&Client{}).EnsureRole(ctx, url, "tok", "transformations", "d")
		if err != nil || id != "r-9" {
			t.Fatalf("EnsureRole = %q, %v", id, err)
		}
	})
}

func TestNamespaces(t *testing.T) {
	ctx := context.Background()
	url := serve(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/catalog/v1/wh/namespaces":
			if r.URL.Query().Get("returnUuids") != "true" {
				t.Errorf("no returnUuids: %s", r.URL.RawQuery)
			}
			if r.URL.Query().Get("pageToken") == "" {
				_, _ = io.WriteString(w, `{"namespaces":[["marts"],["a","b"]],"namespace-uuids":["u1","u2"],"next-page-token":"n"}`)
				return
			}
			_, _ = io.WriteString(w, `{"namespaces":[],"namespace-uuids":[],"next-page-token":"n"}`)
		case r.Method == http.MethodGet && r.URL.Path == "/catalog/v1/wh/namespaces/marts":
			_, _ = io.WriteString(w, `{"namespace":["Marts"],"properties":{"namespace_id":"u1","fairtier.written-by":"transformations"}}`)
		case r.Method == http.MethodGet && r.URL.Path == "/catalog/v1/wh/namespaces/nope":
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodPost && r.URL.Path == "/catalog/v1/wh/namespaces":
			var body struct {
				Namespace  []string          `json:"namespace"`
				Properties map[string]string `json:"properties"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body.Namespace[0] == "marts" {
				w.WriteHeader(http.StatusConflict)
				return
			}
			if body.Properties["k"] != "v" {
				t.Errorf("properties = %v", body.Properties)
			}
			_, _ = io.WriteString(w, `{"namespace":["fresh"],"properties":{}}`)
		case r.Method == http.MethodGet && r.URL.Path == "/catalog/v1/wh/namespaces/marts/tables":
			_, _ = io.WriteString(w, `{"identifiers":[{"namespace":["marts"],"name":"fct"}]}`)
		case r.Method == http.MethodGet && r.URL.Path == "/catalog/v1/wh/namespaces/marts/views":
			_, _ = io.WriteString(w, `{"identifiers":[{"namespace":["marts"],"name":"v"}]}`)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusTeapot)
		}
	})
	c := &Client{}

	got, err := c.ListNamespaces(ctx, url, "tok", "wh")
	if err != nil || len(got) != 1 || got[0].Name != "marts" || got[0].ID != "u1" {
		t.Errorf("ListNamespaces = %+v, %v (nested ones left out)", got, err)
	}
	ns, err := c.GetNamespace(ctx, url, "tok", "wh", "marts")
	if err != nil || ns.ID != "u1" || ns.Name != "Marts" || ns.Properties["fairtier.written-by"] != "transformations" {
		t.Errorf("GetNamespace = %+v, %v", ns, err)
	}
	if ns, err := c.GetNamespace(ctx, url, "tok", "wh", "nope"); ns != nil || err != nil {
		t.Errorf("GetNamespace(missing) = %+v, %v; want nil, nil", ns, err)
	}
	if err := c.CreateNamespaceWithProperties(ctx, url, "tok", "wh", "marts", nil); !errors.Is(err, core.ErrNamespaceExists) {
		t.Errorf("create existing = %v, want ErrNamespaceExists", err)
	}
	if err := c.CreateNamespaceWithProperties(ctx, url, "tok", "wh", "fresh", map[string]string{"k": "v"}); err != nil {
		t.Errorf("create = %v", err)
	}
	if tabs, err := c.ListTabulars(ctx, url, "tok", "wh", "marts"); err != nil || !slices.Equal(tabs, []string{"fct", "v"}) {
		t.Errorf("ListTabulars = %v, %v", tabs, err)
	}
}

func TestRoleNamespaceGrants(t *testing.T) {
	ctx := context.Background()
	var posted map[string][]assignment
	url := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/management/v1/permissions/namespace/u1/assignments" {
			t.Errorf("path = %s", r.URL.Path)
		}
		if r.Method == http.MethodPost {
			_ = json.NewDecoder(r.Body).Decode(&posted)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		_, _ = io.WriteString(w, `{"assignments":[{"type":"ownership","user":"oidc~admin"},{"type":"create","role":"r1"},{"type":"modify","role":"r1"},{"type":"select","role":"r2"}]}`)
	})
	c := &Client{}
	have, err := c.RoleNamespaceGrants(ctx, url, "tok", "u1", "r1")
	if err != nil || !slices.Equal(have, []string{"create", "modify"}) {
		t.Fatalf("RoleNamespaceGrants = %v, %v", have, err)
	}
	if err := c.ChangeRoleNamespaceGrants(ctx, url, "tok", "u1", "r1", []string{"create"}, []string{"ownership"}); err != nil {
		t.Fatal(err)
	}
	want := map[string][]assignment{"writes": {{Type: "create", Role: "r1"}}, "deletes": {{Type: "ownership", Role: "r1"}}}
	if !slices.Equal(posted["writes"], want["writes"]) || !slices.Equal(posted["deletes"], want["deletes"]) {
		t.Errorf("posted = %+v", posted)
	}
}

func TestRoleHasMembers(t *testing.T) {
	answer := ""
	url := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/management/v1/permissions/role/r-1/assignments" {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		_, _ = io.WriteString(w, answer)
	})
	for _, tc := range []struct {
		answer string
		want   bool
	}{
		{`{"assignments":[{"type":"ownership","user":"oidc~admin"}]}`, false},
		{`{"assignments":[{"type":"ownership","user":"oidc~admin"},{"type":"assignee","user":"kubernetes~1"}]}`, true},
	} {
		answer = tc.answer
		got, err := (&Client{}).RoleHasMembers(context.Background(), url, "tok", "r-1")
		if err != nil || got != tc.want {
			t.Errorf("RoleHasMembers(%s) = %v, %v; want %v", tc.answer, got, err, tc.want)
		}
	}
}
