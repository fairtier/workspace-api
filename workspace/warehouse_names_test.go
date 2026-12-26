package workspace_test

import (
	"context"
	"errors"
	"testing"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// catalogLakekeeper is a Lakekeeper with a list of warehouses that a create
// adds to.
type catalogLakekeeper struct {
	mockLakekeeperClient
	warehouses []core.Warehouse
}

func (c *catalogLakekeeper) ListWarehouses(context.Context, string, string) ([]core.Warehouse, error) {
	return append([]core.Warehouse(nil), c.warehouses...), nil
}

func (c *catalogLakekeeper) CreateWarehouse(_ context.Context, _, _, name string, _ core.S3Config) (string, error) {
	c.warehouses = append(c.warehouses, core.Warehouse{ID: "id-" + name, Name: name})
	return name, nil
}

func (c *catalogLakekeeper) GetWarehouseID(_ context.Context, _, _, name string) (string, error) {
	return "id-" + name, nil
}

type labelStore map[string]workspace.WarehouseLabel

func (l labelStore) ListWarehouseLabels(context.Context, string) (map[string]workspace.WarehouseLabel, error) {
	return l, nil
}

// SetWarehouseLabel checks pre and moves the version as the store does.
func (l labelStore) SetWarehouseLabel(_ context.Context, _ string, w core.Warehouse, pre workspace.Precondition) (int64, error) {
	cur := l[w.ID]
	if err := pre.Check("warehouse", cur.Version); err != nil {
		return 0, err
	}
	l[w.ID] = workspace.WarehouseLabel{DisplayName: w.DisplayName, CredentialFingerprint: w.CredentialFingerprint, Version: cur.Version + 1}
	return cur.Version + 1, nil
}

func (l labelStore) DeleteWarehouseLabel(_ context.Context, _, id string, pre workspace.Precondition) error {
	if err := pre.Check("warehouse", l[id].Version); err != nil {
		return err
	}
	delete(l, id)
	return nil
}

func warehouseService(lk *catalogLakekeeper, labels labelStore) *workspace.WarehouseService {
	ws := &workspace.Workspace{Slug: "acme", LakekeeperURL: "https://lk.example.com"}
	return &workspace.WarehouseService{Workspaces: &mockResolver{ws: ws}, Lakekeeper: lk, Tokens: &mockTokenProvider{}, Labels: labels}
}

func TestWarehouseNames(t *testing.T) {
	ctx := context.Background()
	lk := &catalogLakekeeper{warehouses: []core.Warehouse{{ID: "id-default", Name: "default"}}}
	labels := labelStore{}
	svc := warehouseService(lk, labels)

	w, err := svc.CreateWarehouse(ctx, "u", workspace.WarehouseNames{DisplayName: "Default"}, "", nil)
	if err != nil || w.Name != "default-2" || w.DisplayName != "Default" {
		t.Fatalf("derived = %+v, %v; want default-2 shown as Default", w, err)
	}
	if _, err := svc.CreateWarehouse(ctx, "u", workspace.WarehouseNames{Name: "default"}, "", nil); !errors.Is(err, workspace.ErrWarehouseAlreadyExists) {
		t.Errorf("a taken slug: err = %v", err)
	}
	if _, err := svc.CreateWarehouse(ctx, "u", workspace.WarehouseNames{Name: "Bad Name"}, "", nil); !errors.Is(err, workspace.ErrInvalidWarehouseName) {
		t.Errorf("an invalid slug: err = %v", err)
	}

	list, err := svc.ListWarehouses(ctx, "u")
	if err != nil || len(list) != 2 || list[0].DisplayName != "default" || list[1].DisplayName != "Default" {
		t.Fatalf("list = %+v, %v; a warehouse without a label shows its name", list, err)
	}
	got, err := svc.GetWarehouse(ctx, "u", "", "default-2")
	if err != nil || got.ID != "id-default-2" {
		t.Fatalf("by slug = %+v, %v", got, err)
	}
	if _, err := svc.GetWarehouse(ctx, "u", "", "nope"); !errors.Is(err, workspace.ErrWarehouseNotFound) {
		t.Errorf("unknown slug: err = %v", err)
	}

	var inv *workspace.ErrInvalidName
	if _, err := svc.UpdateWarehouse(ctx, "u", "id-default", "Main", "main", workspace.Precondition{}); !errors.As(err, &inv) {
		t.Fatalf("a slug change: err = %v, want ErrInvalidName", err)
	}
	if _, ok := labels["id-default"]; ok {
		t.Error("a refused update stored a label")
	}
	w, err = svc.UpdateWarehouse(ctx, "u", "id-default", "Main", "default", workspace.Precondition{})
	if err != nil || w.DisplayName != "Main" || w.Name != "default" || labels["id-default"].DisplayName != "Main" {
		t.Fatalf("update = %+v, %v; labels %v", w, err, labels)
	}
}

// A warehouse without a label is at version 0; a rename against an older
// version, a no-op included, is refused.
func TestWarehouseVersions(t *testing.T) {
	ctx := context.Background()
	lk := &catalogLakekeeper{warehouses: []core.Warehouse{{ID: "id-default", Name: "default"}}}
	labels := labelStore{}
	svc := warehouseService(lk, labels)
	w, err := svc.GetWarehouse(ctx, "u", "id-default", "")
	if err != nil || w.Version != 0 {
		t.Fatalf("unlabelled = %+v, %v", w, err)
	}
	w, err = svc.UpdateWarehouse(ctx, "u", "id-default", "Main", "", workspace.IfVersion(0))
	if err != nil || w.Version == 0 {
		t.Fatalf("first rename = %+v, %v", w, err)
	}
	var conflict *workspace.ErrVersionConflict
	if _, err := svc.UpdateWarehouse(ctx, "u", "id-default", "Main", "", workspace.IfVersion(0)); !errors.As(err, &conflict) || conflict.Current != w.Version {
		t.Fatalf("stale no-op rename: err = %v", err)
	}
	if _, err := svc.UpdateWarehouse(ctx, "u", "id-default", "Other", "", workspace.IfVersion(w.Version)); err != nil {
		t.Fatal(err)
	}
}
