package workspace_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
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
		CasdoorApps: &mockCasdoorAppManager{listAppsFn: func(context.Context, string) ([]core.CasdoorApp, error) {
			return []core.CasdoorApp{{Name: "lk-acme-jane", ClientID: "jane-client"}, {Name: "acme-console", ClientID: "c"}}, nil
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
