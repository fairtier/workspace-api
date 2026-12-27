package server

import (
	"context"
	"testing"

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
