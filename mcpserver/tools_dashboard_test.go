package mcpserver

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"connectrpc.com/connect"

	dashboardv1 "github.com/fairtier/workspace-api/proto/dashboard/v1"
	"github.com/fairtier/workspace-api/workspace"
)

func (f *fakeWorkspace) GetChangeStatus(ctx context.Context, req *connect.Request[dashboardv1.GetChangeStatusRequest]) (*connect.Response[dashboardv1.GetChangeStatusResponse], error) {
	if err := f.record(ctx, "GetChangeStatus"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statuses = append(f.statuses, req.Msg)
	if f.changeStatus != nil {
		return connect.NewResponse(f.changeStatus), nil
	}
	return connect.NewResponse(&dashboardv1.GetChangeStatusResponse{
		State: dashboardv1.ChangeState_CHANGE_STATE_LOADED,
		Files: []*dashboardv1.FileStatus{{Path: req.Msg.Files[0].Path, Sha: req.Msg.Files[0].Sha, State: dashboardv1.ChangeState_CHANGE_STATE_LOADED}},
	}), nil
}

func rejected() *dashboardv1.GetChangeStatusResponse {
	return &dashboardv1.GetChangeStatusResponse{
		State: dashboardv1.ChangeState_CHANGE_STATE_REJECTED,
		Files: []*dashboardv1.FileStatus{{
			Path: "metrics/orders.yaml", Sha: "b2", State: dashboardv1.ChangeState_CHANGE_STATE_REJECTED,
			Problems: []*dashboardv1.Problem{
				{Path: "metrics/orders.yaml", Line: 24, Message: "yaml: line 24: did not find expected ',' or ']'"},
				{Path: "dashboards/orders.yaml", Message: "dependency error: see https://user:hunter2@example.com/x", ResourceKind: "rill.runtime.v1.Explore", ResourceName: "orders"},
			},
			Affected: []*dashboardv1.AffectedResource{
				{Kind: "rill.runtime.v1.MetricsView", Name: "orders", Path: "metrics/orders.yaml", State: dashboardv1.ChangeState_CHANGE_STATE_NOT_LOADED, Own: true},
				{Kind: "rill.runtime.v1.Explore", Name: "orders", Path: "dashboards/orders.yaml", State: dashboardv1.ChangeState_CHANGE_STATE_REJECTED},
			},
		}},
	}
}

func decode[T any](t *testing.T, raw any) T {
	t.Helper()
	b, _ := json.Marshal(raw)
	var out T
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestMCP_WriteRillFile_RejectedIsASuccessfulResult(t *testing.T) {
	env := newTestEnv(t)
	writePAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceWrite)
	s := env.connect(t, writePAT)
	env.fake.changeStatus = rejected()

	res := call(t, s, "write_repo_file", map[string]any{
		"repo": "rill", "path": "metrics/orders.yaml", "content": "type: metrics_view\n", "message": "add measure", "sha": "b1",
	})
	if res.IsError {
		t.Fatalf("a rejected file is committed; the tool call succeeds: %s", text(res))
	}
	out := decode[writeRepoFileOut](t, res.StructuredContent)
	if out.Sha != "b2" || out.CommitSha != "c2" || out.Rill == nil {
		t.Fatalf("got %+v", out)
	}
	if out.Rill.State != "rejected" || out.Rill.Problems[0].Line != 24 || !strings.Contains(out.Rill.Problems[0].Message, "did not find expected") {
		t.Fatalf("Rill's own message with its line: %+v", out.Rill)
	}
	if out.Rill.Problems[1].Resource != "Explore/orders" || strings.Contains(out.Rill.Problems[1].Message, "hunter2") {
		t.Fatalf("resource named, credentials redacted: %+v", out.Rill.Problems[1])
	}
	if !strings.Contains(out.Rill.Next, "sha b2") || len(out.Rill.Affected) != 2 {
		t.Fatalf("next step names the new sha: %+v", out.Rill)
	}
	req := env.fake.statuses[0]
	if req.CommitSha != "c2" || req.Files[0].Sha != "b2" || req.WaitSeconds != writeStatusWait || req.Target != dashboardv1.Target_TARGET_EDITOR {
		t.Fatalf("status request %+v", req)
	}
}

func TestMCP_WriteTransformationsFile_NoRillCheck(t *testing.T) {
	env := newTestEnv(t)
	writePAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceWrite)
	s := env.connect(t, writePAT)
	res := call(t, s, "write_repo_file", map[string]any{"repo": "transformations", "path": "models/a.sql", "content": "select 1", "message": "m"})
	if res.IsError {
		t.Fatal(text(res))
	}
	if env.fake.called("GetChangeStatus") {
		t.Fatal("only rill-repo writes are checked")
	}
	if out := decode[writeRepoFileOut](t, res.StructuredContent); out.Rill != nil {
		t.Fatalf("got %+v", out)
	}
}

func TestMCP_GetRepoFileStatus(t *testing.T) {
	env := newTestEnv(t)
	readPAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	s := env.connect(t, readPAT)

	res := call(t, s, "get_repo_file_status", map[string]any{"path": "metrics/orders.yaml", "sha": "b2", "wait_seconds": 99})
	if res.IsError {
		t.Fatalf("a read token may check: %s", text(res))
	}
	out := decode[getRepoFileStatusOut](t, res.StructuredContent)
	if out.Rill.State != "loaded" || out.Rill.Next != "" {
		t.Fatalf("got %+v", out)
	}
	if w := env.fake.statuses[0].WaitSeconds; w != writeStatusWait {
		t.Fatalf("wait capped at %d, sent %d", writeStatusWait, w)
	}

	if res := call(t, s, "get_repo_file_status", map[string]any{"repo": "transformations", "path": "models/a.sql", "sha": "b2"}); !res.IsError {
		t.Fatal("only the rill repo is checked")
	}
	if res := call(t, s, "get_repo_file_status", map[string]any{"path": ".env", "sha": "b2"}); !res.IsError {
		t.Fatal("a secrets path is refused")
	}
}

func TestMCP_RillStatusReasonAndPreExisting(t *testing.T) {
	env := newTestEnv(t)
	readPAT, _ := env.mintPAT(t, workspace.ScopeWorkspaceRead)
	s := env.connect(t, readPAT)

	env.fake.changeStatus = &dashboardv1.GetChangeStatusResponse{
		State: dashboardv1.ChangeState_CHANGE_STATE_UNAVAILABLE,
		Files: []*dashboardv1.FileStatus{{
			Path: "m.yaml", Sha: "b2", State: dashboardv1.ChangeState_CHANGE_STATE_UNAVAILABLE,
			UnavailableReason: dashboardv1.UnavailableReason_UNAVAILABLE_REASON_STARTING,
		}},
	}
	out := decode[getRepoFileStatusOut](t, call(t, s, "get_repo_file_status", map[string]any{"path": "m.yaml", "sha": "b2"}).StructuredContent)
	if out.Rill.Reason != "starting" || !strings.Contains(out.Rill.Next, "get_repo_file_status") {
		t.Fatalf("got %+v", out.Rill)
	}

	env.fake.changeStatus = &dashboardv1.GetChangeStatusResponse{
		State: dashboardv1.ChangeState_CHANGE_STATE_LOADED,
		Files: []*dashboardv1.FileStatus{{
			Path: "m.yaml", Sha: "b2", State: dashboardv1.ChangeState_CHANGE_STATE_LOADED,
			Problems: []*dashboardv1.Problem{{Path: "d.yaml", Message: "old", ResourceKind: "rill.runtime.v1.Explore", ResourceName: "d", PreExisting: true}},
			Affected: []*dashboardv1.AffectedResource{{Kind: "rill.runtime.v1.Explore", Name: "d", Path: "d.yaml", State: dashboardv1.ChangeState_CHANGE_STATE_REJECTED, PreExisting: true}},
		}},
	}
	out = decode[getRepoFileStatusOut](t, call(t, s, "get_repo_file_status", map[string]any{"path": "m.yaml", "sha": "b2"}).StructuredContent)
	if out.Rill.State != "loaded" || !out.Rill.Problems[0].PreExisting || !out.Rill.Affected[0].PreExisting {
		t.Fatalf("got %+v", out.Rill)
	}
}
