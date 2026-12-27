package workspace_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// usersFixture is a workspace with service account jane, a reader on
// default, and a second warehouse.
func usersFixture() (*workspace.LakekeeperUserService, *mockLakekeeperClient, map[string][]core.WarehouseAssignment) {
	ws := &workspace.Workspace{
		Slug: "acme", CasdoorOrg: "customer-acme", LakekeeperURL: "https://lk.example.com",
		OIDCClientID: "cid", OIDCClientSecret: "secret", LakekeeperWarehouse: "default",
	}
	assignments := map[string][]core.WarehouseAssignment{
		"wh-default": {{UserID: "oidc~admin/lk-acme-jane", Relation: "select"}},
	}
	lk := &mockLakekeeperClient{
		listWarehousesFn: func(context.Context, string, string) ([]core.Warehouse, error) {
			return []core.Warehouse{{ID: "wh-default", Name: "default"}, {ID: "wh-ext", Name: "ext"}}, nil
		},
		getWarehouseAssignmentsFn: func(_ context.Context, _, _, id string) ([]core.WarehouseAssignment, error) {
			return assignments[id], nil
		},
	}
	svc := &workspace.LakekeeperUserService{
		Workspaces: &mockResolver{ws: ws},
		Members:    adminCaller(),
		CasdoorApps: &mockCasdoorAppManager{listAppsFn: func(context.Context, string) ([]core.CasdoorApp, error) {
			return []core.CasdoorApp{{Organization: "customer-acme", Tags: acmeTags, Name: "lk-acme-jane", ClientID: "jane-client"}, {Name: "acme-console", ClientID: "c"}}, nil
		}},
		Tokens:     &mockTokenProvider{},
		Lakekeeper: lk,
		Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	return svc, lk, assignments
}

func TestLakekeeperUser_GetAndVersion(t *testing.T) {
	ctx := context.Background()
	svc, _, assignments := usersFixture()
	byID, err := svc.GetUser(ctx, "caller", "lk-acme-jane", "")
	if err != nil || byID.Name != "jane" || byID.Role != "reader" || byID.Warehouse != "default" || byID.ClientID != "jane-client" || byID.Version <= 0 {
		t.Fatalf("by id = %+v, %v", byID, err)
	}
	byName, err := svc.GetUser(ctx, "caller", "", "jane")
	if err != nil || byName.ID != byID.ID || byName.Version != byID.Version {
		t.Fatalf("by name = %+v, %v", byName, err)
	}
	if _, err := svc.GetUser(ctx, "caller", "acme-console", ""); !errors.Is(err, core.ErrUserNotFound) {
		t.Errorf("an app that is no service account: err = %v", err)
	}
	// A role changed anywhere moves the version.
	assignments["wh-default"] = []core.WarehouseAssignment{{UserID: "oidc~admin/lk-acme-jane", Relation: "modify"}}
	moved, err := svc.GetUser(ctx, "caller", "lk-acme-jane", "")
	if err != nil || moved.Version == byID.Version || moved.Role != "writer" {
		t.Fatalf("after a role change = %+v, %v", moved, err)
	}
}

func TestLakekeeperUser_Update(t *testing.T) {
	ctx := context.Background()
	svc, lk, _ := usersFixture()
	cur, err := svc.GetUser(ctx, "caller", "lk-acme-jane", "")
	if err != nil {
		t.Fatal(err)
	}
	var conflict *workspace.ErrVersionConflict
	if _, err := svc.UpdateUser(ctx, "caller", "lk-acme-jane", "writer", "ext", workspace.IfVersion(cur.Version+1)); !errors.As(err, &conflict) || conflict.Current != cur.Version {
		t.Fatalf("stale update: err = %v", err)
	}
	if _, err := svc.UpdateUser(ctx, "caller", "lk-acme-jane", "owner", "", workspace.Precondition{}); !errors.Is(err, workspace.ErrInvalidRole) {
		t.Fatalf("bad role: err = %v", err)
	}
	if _, err := svc.UpdateUser(ctx, "caller", "lk-acme-jane", "", "nope", workspace.Precondition{}); !errors.Is(err, workspace.ErrWarehouseNotFound) {
		t.Fatalf("unknown warehouse: err = %v", err)
	}
	if _, err := svc.UpdateUser(ctx, "caller", "lk-other-jane", "writer", "", workspace.Precondition{}); !errors.Is(err, core.ErrUserNotFound) {
		t.Fatalf("another workspace's account: err = %v", err)
	}
	if len(lk.assigned)+len(lk.removed) != 0 {
		t.Fatalf("refused updates touched roles: %v %v", lk.assigned, lk.removed)
	}
	// The same state again still sets it, so a role left behind on another
	// warehouse by a half-done move goes.
	if _, err := svc.UpdateUser(ctx, "caller", "lk-acme-jane", "reader", "default", workspace.IfVersion(cur.Version)); err != nil ||
		!slices.Equal(lk.assigned, []string{"wh-default/oidc~admin/lk-acme-jane/reader"}) || !slices.Equal(lk.removed, []string{"wh-ext/oidc~admin/lk-acme-jane"}) {
		t.Fatalf("same-state update: %v, assigned %v, removed %v", err, lk.assigned, lk.removed)
	}
	lk.assigned, lk.removed = nil, nil
	if _, err := svc.UpdateUser(ctx, "caller", "lk-acme-jane", "writer", "ext", workspace.IfVersion(cur.Version)); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(lk.assigned, []string{"wh-ext/oidc~admin/lk-acme-jane/writer"}) || !slices.Equal(lk.removed, []string{"wh-default/oidc~admin/lk-acme-jane"}) {
		t.Errorf("assigned %v, removed %v; want writer on ext and nothing on default", lk.assigned, lk.removed)
	}
}

func TestLakekeeperUser_RemoveChecksVersion(t *testing.T) {
	ctx := context.Background()
	svc, lk, _ := usersFixture()
	var conflict *workspace.ErrVersionConflict
	if err := svc.RemoveUser(ctx, "caller", "lk-acme-jane", workspace.IfVersion(1)); !errors.As(err, &conflict) {
		t.Fatalf("stale remove: err = %v", err)
	}
	if len(lk.deletedUsers) != 0 {
		t.Fatal("a refused remove deleted the user")
	}
	if err := svc.RemoveUser(ctx, "caller", "lk-acme-gone", workspace.IfVersion(1)); !errors.Is(err, core.ErrUserNotFound) {
		t.Fatalf("remove of one gone, with a version: err = %v", err)
	}
	cur, _ := svc.GetUser(ctx, "caller", "lk-acme-jane", "")
	if err := svc.RemoveUser(ctx, "caller", "lk-acme-jane", workspace.IfVersion(cur.Version)); err != nil {
		t.Fatal(err)
	}
}

// rotationFixture is usersFixture whose Casdoor keeps the secret
// SetAppSecret stores, as Casdoor does.
func rotationFixture() (*workspace.LakekeeperUserService, *mockCasdoorAppManager) {
	svc, _, _ := usersFixture()
	stored := "jane-secret"
	apps := &mockCasdoorAppManager{
		listAppsFn: func(context.Context, string) ([]core.CasdoorApp, error) {
			return []core.CasdoorApp{{Organization: "customer-acme", Tags: acmeTags, Name: "lk-acme-jane", ClientID: "jane-client", ClientSecret: stored}}, nil
		},
	}
	apps.setSecretFn = func(_, _, secret string) error { stored = secret; return nil }
	svc.CasdoorApps = apps
	return svc, apps
}

func TestLakekeeperUser_RotateSecret(t *testing.T) {
	ctx := context.Background()
	svc, apps := rotationFixture()
	cur, err := svc.GetUser(ctx, "caller", "lk-acme-jane", "")
	if err != nil {
		t.Fatal(err)
	}
	got, err := svc.RotateUserSecret(ctx, "caller", "lk-acme-jane", workspace.IfVersion(cur.Version))
	if err != nil {
		t.Fatal(err)
	}
	if len(got.ClientSecret) != 64 || got.ClientSecret == "jane-secret" {
		t.Errorf("new secret = %q, want 64 fresh hex characters", got.ClientSecret)
	}
	if !slices.Equal(apps.secrets, []string{"lk-acme-jane=" + got.ClientSecret}) {
		t.Errorf("stored %v, want the returned secret on lk-acme-jane", apps.secrets)
	}
	if got.ID != cur.ID || got.ClientID != cur.ClientID || got.Role != cur.Role || got.Warehouse != cur.Warehouse {
		t.Errorf("rotated = %+v, want everything but the secret kept from %+v", got, cur)
	}
	if got.Version == cur.Version {
		t.Error("a rotation did not move the version")
	}
	// The version answered is the one a read now shows.
	after, err := svc.GetUser(ctx, "caller", "lk-acme-jane", "")
	if err != nil || after.Version != got.Version || after.ClientSecret != "" {
		t.Fatalf("read after = %+v, %v; want version %d and no secret", after, err, got.Version)
	}
	// A second rotation against the old version is refused, and stores nothing.
	var conflict *workspace.ErrVersionConflict
	if _, err := svc.RotateUserSecret(ctx, "caller", "lk-acme-jane", workspace.IfVersion(cur.Version)); !errors.As(err, &conflict) || conflict.Current != got.Version {
		t.Fatalf("stale rotation: err = %v", err)
	}
	if len(apps.secrets) != 1 {
		t.Errorf("a refused rotation stored a secret: %v", apps.secrets)
	}
}

func TestLakekeeperUser_RotateSecretRefusals(t *testing.T) {
	ctx := context.Background()
	svc, apps := rotationFixture()
	for _, id := range []string{"lk-other-jane", "acme-console", "lk-acme-", "lk-acme-gone"} {
		if _, err := svc.RotateUserSecret(ctx, "caller", id, workspace.IfVersion(1)); !errors.Is(err, core.ErrUserNotFound) {
			t.Errorf("%s: err = %v, want ErrUserNotFound", id, err)
		}
	}
	cur, _ := svc.GetUser(ctx, "caller", "lk-acme-jane", "")
	apps.setSecretFn = func(string, string, string) error { return errors.New("casdoor down") }
	if _, err := svc.RotateUserSecret(ctx, "caller", "lk-acme-jane", workspace.IfVersion(cur.Version)); err == nil {
		t.Error("a failed store answered a secret")
	}
	if len(apps.secrets) != 1 {
		t.Errorf("SetAppSecret calls = %v, want only the one that failed", apps.secrets)
	}
}

// The version depends on the secret only through a digest keyed with the
// workspace's admin secret.
func TestLakekeeperUser_VersionKeyedOnAdminSecret(t *testing.T) {
	ctx := context.Background()
	svc, _ := rotationFixture()
	a, err := svc.GetUser(ctx, "caller", "lk-acme-jane", "")
	if err != nil {
		t.Fatal(err)
	}
	ws, _ := svc.Workspaces.GetWorkspaceByUser(ctx, "caller")
	ws.OIDCClientSecret = "another-admin-secret"
	b, err := svc.GetUser(ctx, "caller", "lk-acme-jane", "")
	if err != nil {
		t.Fatal(err)
	}
	if a.Version == b.Version {
		t.Error("the version does not depend on the admin secret's key")
	}
}

func TestLakekeeperUser_AddValidatesName(t *testing.T) {
	ctx := context.Background()
	svc, apps := rotationFixture()
	for _, name := range []string{"Jane", "jane_doe", "-jane", "jane-", "jane.doe", "jane doe", strings.Repeat("a", 64), "j\u00e1n"} {
		_, err := svc.AddUser(ctx, "caller", name, "reader", "default")
		var invalid *workspace.ErrInvalidName
		if !errors.As(err, &invalid) || invalid.Field != "name" {
			t.Errorf("%q: err = %v, want ErrInvalidName on name", name, err)
		}
	}
	// A label must also fit Casdoor's 100 once prefixed ("lk-<slug>-").
	ws, _ := svc.Workspaces.GetWorkspaceByUser(ctx, "caller")
	ws.Slug = strings.Repeat("s", 40)
	_, err := svc.AddUser(ctx, "caller", strings.Repeat("a", 63), "reader", "default")
	var invalid *workspace.ErrInvalidName
	if !errors.As(err, &invalid) || !strings.Contains(invalid.Msg, "at most 56") {
		t.Errorf("too long with the prefix: err = %v", err)
	}
	if len(apps.addedApps) != 0 {
		t.Error("a refused name reached Casdoor")
	}
}

// The organization holds the box's own client-credentials applications
// (DuckFlight, the worker, Rill) beside the service accounts: ListUsers and
// GetUser show only the workspace's "lk-<slug>-" ones, never another
// application's client id.
func TestLakekeeperUser_ReadsShowOnlyTheWorkspaceAccounts(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := usersFixture()
	svc.CasdoorApps = &mockCasdoorAppManager{listAppsFn: func(context.Context, string) ([]core.CasdoorApp, error) {
		return []core.CasdoorApp{
			{Organization: "customer-acme", Tags: acmeTags, Name: "lk-acme-jane", ClientID: "jane-client"},
			{Name: "duckflight", ClientID: "duckflight-client"},
			{Name: "dlt-worker", ClientID: "worker-client"},
			{Name: "rill-iceberg", ClientID: "rill-client"},
			{Name: "lk-other-bob", ClientID: "other-client"},
			{Organization: "customer-acme", Tags: acmeTags, Name: "lk-acme-", ClientID: "empty-client"},
		}, nil
	}}
	users, err := svc.ListUsers(ctx, "caller")
	if err != nil {
		t.Fatal(err)
	}
	if len(users) != 1 || users[0].ID != "lk-acme-jane" || users[0].ClientID != "jane-client" {
		t.Errorf("ListUsers = %+v, want lk-acme-jane alone", users)
	}
	for _, id := range []string{"duckflight", "dlt-worker", "rill-iceberg", "lk-other-bob", "lk-acme-"} {
		if u, err := svc.GetUser(ctx, "caller", id, ""); !errors.Is(err, core.ErrUserNotFound) {
			t.Errorf("GetUser(id %q) = %+v, %v, want ErrUserNotFound", id, u, err)
		}
		if u, err := svc.GetUser(ctx, "caller", "", id); !errors.Is(err, core.ErrUserNotFound) {
			t.Errorf("GetUser(name %q) = %+v, %v, want ErrUserNotFound", id, u, err)
		}
	}
}
