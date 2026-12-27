package casdoor

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/fairtier/workspace-api/core"
)

// fakeCasdoorApps serves get-application and update-application for one
// application. Casdoor 4.29 writes the named columns and every other
// non-empty field of the body; the fake stores only the named columns, and
// the tests check the body instead.
type fakeCasdoorApps struct {
	mu        sync.Mutex
	app       map[string]any
	updateAns string // "Affected" by default
	failGet   bool   // every get after the first fails
	// lenientGet answers a get for "<name>-org-<x>" with the application
	// <name>, as Casdoor 4.29 does (util.GetSharedOrgFromApp).
	lenientGet bool
	gets       int
	// addErr, when set, is the error status add-application answers (as
	// Casdoor 4.29 does for a name its unique key already holds).
	addErr string
	query  []string
	body   map[string]any
}

func (f *fakeCasdoorApps) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	answer := func(data any) { _ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "data": data}) }
	switch r.URL.Path {
	case "/api/get-application":
		f.gets++
		if f.failGet && f.gets > 1 {
			http.Error(w, "down", http.StatusBadGateway)
			return
		}
		id := r.URL.Query().Get("id")
		if f.lenientGet {
			id, _, _ = strings.Cut(id, "-org-")
		}
		if id != "admin/"+f.app["name"].(string) {
			answer(nil)
			return
		}
		answer(f.app)
	case "/api/add-application", "/api/delete-application":
		f.query = append(f.query, r.URL.Path)
		if r.URL.Path == "/api/add-application" && f.addErr != "" {
			_ = json.NewEncoder(w).Encode(map[string]any{"status": "error", "msg": f.addErr})
			return
		}
		answer("Affected")
	case "/api/update-application":
		f.query = append(f.query, r.URL.RawQuery)
		b, _ := io.ReadAll(r.Body)
		f.body = map[string]any{}
		_ = json.Unmarshal(b, &f.body)
		if f.updateAns != "" {
			answer(f.updateAns)
			return
		}
		for _, col := range strings.Split(r.URL.Query().Get("columns"), ",") {
			f.app[col] = f.body[col]
		}
		answer("Affected")
	default:
		http.NotFound(w, r)
	}
}

func newFakeApps(t *testing.T) (*fakeCasdoorApps, *AppManager) {
	f := &fakeCasdoorApps{app: map[string]any{
		"owner": "admin", "name": "lk-acme-jane", "organization": "customer-acme",
		"clientId": "jane-client", "clientSecret": "old", "tags": []string{"dcr"},
		"grantTypes": []string{"client_credentials"}, "expireInHours": 168,
	}}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, &AppManager{Endpoint: srv.URL, ClientID: "admin-id", ClientSecret: "admin-secret"}
}

func TestSetAppSecret_WritesOnlyTheSecretColumn(t *testing.T) {
	f, m := newFakeApps(t)
	if err := m.SetAppSecret(t.Context(), "customer-acme", "lk-acme-jane", "new"); err != nil {
		t.Fatal(err)
	}
	if len(f.query) != 1 || f.query[0] != "columns=clientSecret&id=admin%2Flk-acme-jane" && f.query[0] != "id=admin%2Flk-acme-jane&columns=clientSecret" {
		t.Errorf("update query = %v, want id=admin/lk-acme-jane and columns=clientSecret", f.query)
	}
	// The key and the secret only: the rest of the application as read
	// would write back what a concurrent change replaced (Casdoor stores
	// every field sent).
	if len(f.body) != 4 || f.body["clientSecret"] != "new" || f.body["owner"] != "admin" ||
		f.body["name"] != "lk-acme-jane" || f.body["organization"] != "customer-acme" {
		t.Errorf("update body = %v, want owner, name, organization and clientSecret only", f.body)
	}
	if f.app["clientSecret"] != "new" {
		t.Errorf("stored secret = %v", f.app["clientSecret"])
	}
}

func TestSetAppSecret_Refusals(t *testing.T) {
	_, m := newFakeApps(t)
	if err := m.SetAppSecret(t.Context(), "customer-acme", "lk-acme-gone", "new"); !errors.Is(err, core.ErrUserNotFound) {
		t.Errorf("missing app: err = %v", err)
	}
	f, m := newFakeApps(t)
	if err := m.SetAppSecret(t.Context(), "customer-other", "lk-acme-jane", "new"); !errors.Is(err, core.ErrUserNotFound) || len(f.query) != 0 {
		t.Errorf("another organization's app: err = %v, updates %v", err, f.query)
	}
	f, m = newFakeApps(t)
	f.updateAns = "Unaffected"
	if err := m.SetAppSecret(t.Context(), "customer-acme", "lk-acme-jane", "new"); err == nil {
		t.Error("an unaffected update reported success")
	}
}

// Once Casdoor says Affected the old secret is gone: a read-back that fails
// must not turn the rotation into an error that loses the new secret.
func TestSetAppSecret_ReadBackFailureIsNotAnError(t *testing.T) {
	f, m := newFakeApps(t)
	f.failGet = true
	if err := m.SetAppSecret(t.Context(), "customer-acme", "lk-acme-jane", "new"); err != nil {
		t.Errorf("err = %v, want success after Affected", err)
	}
}

// A read-back that shows another secret is an error.
func TestSetAppSecret_ReadBackMismatch(t *testing.T) {
	f, m := newFakeApps(t)
	f.updateAns = "Affected" // answers Affected without storing it
	if err := m.SetAppSecret(t.Context(), "customer-acme", "lk-acme-jane", "new"); err == nil {
		t.Error("a secret Casdoor does not hold was reported stored")
	}
}

// The lifetime is written as the secret is: the key and the one column.
func TestSetAppTokenLifetime_WritesOnlyThatColumn(t *testing.T) {
	f, m := newFakeApps(t)
	if err := m.SetAppTokenLifetime(t.Context(), "customer-acme", "lk-acme-jane", core.ServiceAccountTokenHours); err != nil {
		t.Fatal(err)
	}
	if len(f.query) != 1 || f.query[0] != "columns=expireInHours&id=admin%2Flk-acme-jane" && f.query[0] != "id=admin%2Flk-acme-jane&columns=expireInHours" {
		t.Errorf("update query = %v, want id=admin/lk-acme-jane and columns=expireInHours", f.query)
	}
	// The key and the lifetime only: a secret read before a concurrent
	// rotation must not be written back (Casdoor stores every field sent).
	if len(f.body) != 4 || f.body["expireInHours"] != float64(1) || f.body["owner"] != "admin" ||
		f.body["name"] != "lk-acme-jane" || f.body["organization"] != "customer-acme" {
		t.Errorf("update body = %v, want owner, name, organization and expireInHours only", f.body)
	}
	if f.app["expireInHours"] != float64(1) {
		t.Errorf("stored lifetime = %v", f.app["expireInHours"])
	}
	f, m = newFakeApps(t)
	if err := m.SetAppTokenLifetime(t.Context(), "customer-other", "lk-acme-jane", 1); !errors.Is(err, core.ErrUserNotFound) || len(f.query) != 0 {
		t.Errorf("another organization's app: err = %v, updates %v", err, f.query)
	}
	f, m = newFakeApps(t)
	f.updateAns = "Affected" // without storing it
	if err := m.SetAppTokenLifetime(t.Context(), "customer-acme", "lk-acme-jane", 1); err == nil {
		t.Error("a lifetime Casdoor does not hold was reported stored")
	}
}

// The tag is written as the secret is: the key and the one column, the
// application's tags as read with the new one after them ("dcr" kept).
func TestAddAppTag_WritesOnlyTheTags(t *testing.T) {
	f, m := newFakeApps(t)
	if wrote, err := m.AddAppTag(t.Context(), "customer-acme", "lk-acme-jane", "workspace:acme", "workspace:"); err != nil || !wrote {
		t.Fatal(wrote, err)
	}
	if len(f.query) != 1 || f.query[0] != "columns=tags&id=admin%2Flk-acme-jane" && f.query[0] != "id=admin%2Flk-acme-jane&columns=tags" {
		t.Errorf("update query = %v, want id=admin/lk-acme-jane and columns=tags", f.query)
	}
	tags, _ := f.body["tags"].([]any)
	if len(f.body) != 4 || len(tags) != 2 || tags[0] != "dcr" || tags[1] != "workspace:acme" || f.body["owner"] != "admin" ||
		f.body["name"] != "lk-acme-jane" || f.body["organization"] != "customer-acme" {
		t.Errorf("update body = %v, want owner, name, organization and tags [dcr workspace:acme] only", f.body)
	}
	// Already tagged: nothing is written.
	if wrote, err := m.AddAppTag(t.Context(), "customer-acme", "lk-acme-jane", "workspace:acme", "workspace:"); err != nil || wrote || len(f.query) != 1 {
		t.Errorf("second call: wrote %v, err = %v, updates %v", wrote, err, f.query)
	}
	f, m = newFakeApps(t)
	if _, err := m.AddAppTag(t.Context(), "customer-other", "lk-acme-jane", "workspace:acme", "workspace:"); !errors.Is(err, core.ErrUserNotFound) || len(f.query) != 0 {
		t.Errorf("another organization's app: err = %v, updates %v", err, f.query)
	}
	f, m = newFakeApps(t)
	f.updateAns = "Affected" // without storing it
	if _, err := m.AddAppTag(t.Context(), "customer-acme", "lk-acme-jane", "workspace:acme", "workspace:"); err == nil {
		t.Error("tags Casdoor does not hold were reported stored")
	}
}

// Tagged by another workspace between the caller's list and this read: not
// the caller's, and never given a second workspace tag.
func TestAddAppTag_ClaimedMeanwhile(t *testing.T) {
	f, m := newFakeApps(t)
	f.app["tags"] = []string{"dcr", "workspace:acme-x"}
	if wrote, err := m.AddAppTag(t.Context(), "customer-acme", "lk-acme-jane", "workspace:acme", "workspace:"); !errors.Is(err, core.ErrUserNotFound) || wrote || len(f.query) != 0 {
		t.Errorf("wrote %v, err = %v, updates %v", wrote, err, f.query)
	}
}

// Casdoor 4.29 reads "<a>-org-<b>" as application a: such a name is never
// read, written or created, and a read that answers another application's
// name is not taken for the one asked.
func TestAppNames_SharedOrgMarker(t *testing.T) {
	f, m := newFakeApps(t)
	f.lenientGet = true // answers lk-acme-jane for lk-acme-jane-org-x, as Casdoor does
	if err := m.SetAppSecret(t.Context(), "customer-acme", "lk-acme-jane-org-x", "new"); !errors.Is(err, core.ErrUserNotFound) || len(f.query) != 0 {
		t.Errorf("SetAppSecret: err = %v, updates %v", err, f.query)
	}
	if _, err := m.AddAppTag(t.Context(), "customer-acme", "lk-acme-jane-org-x", "workspace:acme", "workspace:"); !errors.Is(err, core.ErrUserNotFound) || len(f.query) != 0 {
		t.Errorf("AddAppTag: err = %v, updates %v", err, f.query)
	}
	if _, err := m.AddApp(t.Context(), "customer-acme", "lk-acme-jane-org-x", "workspace:acme"); !errors.Is(err, ErrUnreadableAppName) {
		t.Errorf("AddApp: err = %v", err)
	}
}

// A read-back after creation that shows another application (here one
// without the new tag: someone replaced it meanwhile) is an error, and
// nothing is deleted, since it may be anyone's.
func TestAddApp_ReadBackOfAnotherApplication(t *testing.T) {
	f, m := newFakeApps(t)
	if _, err := m.AddApp(t.Context(), "customer-acme", "lk-acme-jane", "workspace:acme"); err == nil {
		t.Fatal("another application's pair was returned")
	}
	if !slices.Equal(f.query, []string{"/api/add-application"}) {
		t.Errorf("requests = %v, want the add alone", f.query)
	}
}

// ListApps reports each application's token lifetime, organization, tags
// and whether its pair is confined ("dcr").
func TestListApps_TokenLifetime(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "ok", "data": []map[string]any{
			{
				"name": "lk-acme-jane", "clientId": "j", "grantTypes": []string{"client_credentials"}, "expireInHours": 168,
				"organization": "customer-acme", "tags": []string{"dcr", "workspace:acme"},
			},
			{"name": "acme-console", "clientId": "c", "grantTypes": []string{"authorization_code"}, "expireInHours": 168},
			{"name": "lk-acme-ancient", "clientId": "a", "grantTypes": []string{"client_credentials"}, "organization": "customer-acme"},
		}})
	}))
	t.Cleanup(srv.Close)
	m := &AppManager{Endpoint: srv.URL, ClientID: "admin-id", ClientSecret: "admin-secret"}
	apps, err := m.ListApps(t.Context(), "customer-acme")
	if err != nil || len(apps) != 2 || apps[1].Confined || apps[0].Name != "lk-acme-jane" || apps[0].TokenLifetimeHours != 168 ||
		apps[0].Organization != "customer-acme" || !slices.Equal(apps[0].Tags, []string{"dcr", "workspace:acme"}) || !apps[0].Confined {
		t.Errorf("ListApps = %+v, %v", apps, err)
	}
}

// A name Casdoor already holds, in this organization or another, is
// core.ErrUserAlreadyExists, whose text names nothing of the holder (the
// database's own error does); a failed add of a free name stays an error.
func TestAddApp_NameTaken(t *testing.T) {
	f, m := newFakeApps(t)
	f.addErr = `pq: duplicate key value violates unique constraint "application_pkey"`
	_, err := m.AddApp(t.Context(), "customer-other", "lk-acme-jane", "workspace:other")
	if !errors.Is(err, core.ErrUserAlreadyExists) || err.Error() != core.ErrUserAlreadyExists.Error() {
		t.Errorf("taken by another organization: err = %v", err)
	}
	if _, err := m.AddApp(t.Context(), "customer-acme", "lk-acme-free", "workspace:acme"); err == nil || errors.Is(err, core.ErrUserAlreadyExists) {
		t.Errorf("a failed add of a free name: err = %v", err)
	}
	// The read-back fails too: the add's own error, never "taken".
	f, m = newFakeApps(t)
	f.addErr = "casdoor is down"
	f.failGet = true
	f.gets = 1
	if _, err := m.AddApp(t.Context(), "customer-acme", "lk-acme-jane", "workspace:acme"); err == nil || errors.Is(err, core.ErrUserAlreadyExists) {
		t.Errorf("a failed add whose read-back fails: err = %v", err)
	}
}

// The confinement is written as the tag is: the key and the tags as read
// with "dcr" after them, only for an application whose one workspace tag is
// the owner's; already confined, nothing is written.
func TestConfineApp(t *testing.T) {
	f, m := newFakeApps(t)
	f.app["tags"] = []string{"workspace:acme"}
	if wrote, err := m.ConfineApp(t.Context(), "customer-acme", "lk-acme-jane", "workspace:acme", "workspace:"); err != nil || !wrote {
		t.Fatal(wrote, err)
	}
	if len(f.query) != 1 || f.query[0] != "columns=tags&id=admin%2Flk-acme-jane" && f.query[0] != "id=admin%2Flk-acme-jane&columns=tags" {
		t.Errorf("update query = %v, want id=admin/lk-acme-jane and columns=tags", f.query)
	}
	tags, _ := f.body["tags"].([]any)
	if len(f.body) != 4 || len(tags) != 2 || tags[0] != "workspace:acme" || tags[1] != "dcr" || f.body["owner"] != "admin" ||
		f.body["name"] != "lk-acme-jane" || f.body["organization"] != "customer-acme" {
		t.Errorf("update body = %v, want owner, name, organization and tags [workspace:acme dcr] only", f.body)
	}
	if wrote, err := m.ConfineApp(t.Context(), "customer-acme", "lk-acme-jane", "workspace:acme", "workspace:"); err != nil || wrote || len(f.query) != 1 {
		t.Errorf("second call: wrote %v, err = %v, updates %v", wrote, err, f.query)
	}
	for _, tt := range []struct {
		name string
		tags []string
		org  string
		app  string
	}{
		{"another workspace's", []string{"workspace:acme-x"}, "customer-acme", "lk-acme-jane"},
		{"tagged for two", []string{"workspace:acme", "workspace:acme-x"}, "customer-acme", "lk-acme-jane"},
		{"no workspace's", nil, "customer-acme", "lk-acme-jane"},
		{"another organization's", []string{"workspace:acme"}, "customer-other", "lk-acme-jane"},
		{"read as another application", []string{"workspace:acme"}, "customer-acme", "lk-acme-jane-org-x"},
	} {
		f, m := newFakeApps(t)
		f.lenientGet = true
		f.app["tags"] = tt.tags
		if wrote, err := m.ConfineApp(t.Context(), tt.org, tt.app, "workspace:acme", "workspace:"); !errors.Is(err, core.ErrUserNotFound) || wrote || len(f.query) != 0 {
			t.Errorf("%s: wrote %v, err = %v, updates %v", tt.name, wrote, err, f.query)
		}
	}
	f, m = newFakeApps(t)
	f.app["tags"] = []string{"workspace:acme"}
	f.updateAns = "Affected" // without storing it
	if _, err := m.ConfineApp(t.Context(), "customer-acme", "lk-acme-jane", "workspace:acme", "workspace:"); err == nil {
		t.Error("tags Casdoor does not hold were reported stored")
	}
}
