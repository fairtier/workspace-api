package server

import (
	"errors"
	"testing"

	"connectrpc.com/connect"

	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// A delete refused because something still names the resource is
// FailedPrecondition, with the user's message as is and an InUse detail
// naming each dependant, so a client can word it in its own language.
func TestDomainError_InUse(t *testing.T) {
	err := domainError(workspace.InUse([]workspace.Dependant{
		{Kind: workspace.DependantWorkflow, ID: "w1", Slug: "nightly", DisplayName: "Nightly"},
		{Kind: workspace.DependantTransformation, ID: "t1", Slug: "marts", DisplayName: "Marts"},
	}))
	var cerr *connect.Error
	if !errors.As(err, &cerr) || cerr.Code() != connect.CodeFailedPrecondition {
		t.Fatalf("code = %v", err)
	}
	if cerr.Message() != "used by workflow nightly and transformation marts; remove it there first" {
		t.Errorf("message = %q", cerr.Message())
	}
	var got *pipelinev1.InUse
	for _, d := range cerr.Details() {
		v, derr := d.Value()
		if derr != nil {
			t.Fatal(derr)
		}
		if m, ok := v.(*pipelinev1.InUse); ok {
			got = m
		}
	}
	if got == nil || len(got.Dependants) != 2 {
		t.Fatalf("InUse detail = %v", got)
	}
	w, tr := got.Dependants[0], got.Dependants[1]
	if w.Kind != "workflow" || w.Id != "w1" || w.Slug != "nightly" || w.DisplayName != "Nightly" {
		t.Errorf("first dependant = %v", w)
	}
	if tr.Kind != "transformation" || tr.Id != "t1" || tr.Slug != "marts" || tr.DisplayName != "Marts" {
		t.Errorf("second dependant = %v", tr)
	}
}
