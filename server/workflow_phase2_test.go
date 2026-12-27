package server

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"

	"github.com/fairtier/workspace-api/core"
	workflowv1 "github.com/fairtier/workspace-api/proto/workflow/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// A step's policy fields have presence: an absent one is kept from the
// stored step (Keep), a present one, zero included, replaces it.
func TestStepsFromPB_PolicyPresence(t *testing.T) {
	steps := stepsFromPB([]*workflowv1.WorkflowStep{
		{Kind: "pipeline", RefId: "11111111-1111-4111-8111-111111111111"},
		{Kind: "pipeline", RefId: "11111111-1111-4111-8111-222222222222", Retries: proto.Int32(0), RetryDelaySeconds: proto.Int32(30), OnFailure: proto.String("continue")},
	})
	if want := workspace.KeepRetries | workspace.KeepRetryDelay | workspace.KeepOnFailure; steps[0].Keep != want {
		t.Fatalf("absent policy: Keep = %v, want all kept", steps[0].Keep)
	}
	if s := steps[1]; s.Keep != 0 || s.Retries != 0 || s.RetryDelaySeconds != 30 || s.OnFailure != "continue" {
		t.Fatalf("present policy = %+v, want nothing kept and the values as sent", s)
	}
}

func TestCancelWorkflowRunRequiresIDs(t *testing.T) {
	s := &WorkflowServer{Service: &workspace.WorkflowService{}}
	ctx := core.ContextWithUserID(context.Background(), "customer-acme/alice")
	for name, req := range map[string]*workflowv1.CancelWorkflowRunRequest{
		"no run":      {WorkflowId: "11111111-1111-4111-8111-111111111111"},
		"no workflow": {RunId: "11111111-1111-4111-8111-111111111111"},
	} {
		_, err := s.CancelWorkflowRun(ctx, connect.NewRequest(req))
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: code = %v, want InvalidArgument", name, connect.CodeOf(err))
		}
	}
	if _, err := s.CancelWorkflowRun(context.Background(), connect.NewRequest(&workflowv1.CancelWorkflowRunRequest{})); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Errorf("anonymous cancel: code = %v, want Unauthenticated", connect.CodeOf(err))
	}
}

func TestWorkflowRunAlreadyFinishedIsFailedPrecondition(t *testing.T) {
	if code := connect.CodeOf(domainError(workspace.ErrWorkflowRunAlreadyFinished)); code != connect.CodeFailedPrecondition {
		t.Fatalf("code = %v, want FailedPrecondition", code)
	}
}

// The step run's allowance travels both ways, and the workflow carries its
// latest run's id and cancel.
func TestWorkflowPB_MaxAttemptsAndLastRun(t *testing.T) {
	sr, err := stepRunFromReport(&workflowv1.WorkflowStepRunReport{Position: 0, Kind: "pipeline", Status: "running", Attempt: 2, MaxAttempts: 3})
	if err != nil || sr.MaxAttempts != 3 || sr.Attempt != 2 {
		t.Fatalf("stepRunFromReport = %+v, %v", sr, err)
	}
	pb := workflowRunToPB(&workspace.WorkflowRun{ID: "r", StepRuns: []workspace.WorkflowStepRun{sr}})
	if got := pb.StepRuns[0]; got.MaxAttempts != 3 || got.Attempt != 2 {
		t.Fatalf("workflowRunToPB step = %+v", got)
	}
	at := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	w := workflowToPB(&workspace.Workflow{LastRunID: "r", LastRunStatus: "running", LastRunCancelRequestedAt: &at})
	if w.LastRunId != "r" || w.LastRunCancelRequestedAt != "2026-12-27T10:00:00Z" {
		t.Fatalf("workflowToPB last run = %q, %q", w.LastRunId, w.LastRunCancelRequestedAt)
	}
	if w := workflowToPB(&workspace.Workflow{}); w.LastRunId != "" || w.LastRunCancelRequestedAt != "" {
		t.Fatalf("never run: %q, %q", w.LastRunId, w.LastRunCancelRequestedAt)
	}
}
