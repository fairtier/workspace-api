package mcpserver

import (
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

// list_connections and list_warehouses answer with what identifies each one
// and its state, never a credential, a fingerprint of one or the granting
// account's email.
func TestMCP_ListConnectionsAndWarehouses(t *testing.T) {
	env := newTestEnv(t)
	pat, _ := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	s := env.connect(t, pat)

	res := call(t, s, "list_connections", nil)
	if res.IsError || strings.Contains(text(res), fakeSecret) {
		t.Fatalf("list_connections: %s", text(res))
	}
	conns := structured[listConnectionsOut](t, res).Connections
	want := connectionSummary{ID: "c1", Name: "Sheets", Slug: "sheets", Type: "google", Status: "active", CreatedAt: "2026-01-02T03:04:05Z", Version: "3"}
	unnamed := connectionSummary{ID: "c2", Slug: "finance", Type: "google", Status: "active", Version: "1"}
	if len(conns) != 2 || conns[0] != want || conns[1] != unnamed {
		t.Errorf("list_connections = %+v, want [%+v %+v]", conns, want, unnamed)
	}

	res = call(t, s, "list_warehouses", nil)
	if res.IsError || strings.Contains(text(res), fakeSecret) {
		t.Fatalf("list_warehouses: %s", text(res))
	}
	whs := structured[listWarehousesOut](t, res).Warehouses
	wantWH := warehouseSummary{ID: "wh1", Name: "Lake", Slug: "lake", Type: "CLOUDFLARE_R2", IsDefault: true, Version: "1"}
	if len(whs) != 1 || whs[0] != wantWH {
		t.Errorf("list_warehouses = %+v, want [%+v]", whs, wantWH)
	}
}
