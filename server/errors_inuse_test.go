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

// A write against a version the resource is no longer at is ABORTED, with
// the current version in a VersionConflict detail.
func TestDomainError_VersionConflict(t *testing.T) {
	err := domainError(&workspace.ErrVersionConflict{Kind: "pipeline", Current: 42})
	var cerr *connect.Error
	if !errors.As(err, &cerr) || cerr.Code() != connect.CodeAborted {
		t.Fatalf("code = %v", err)
	}
	var got *pipelinev1.VersionConflict
	for _, d := range cerr.Details() {
		v, derr := d.Value()
		if derr != nil {
			t.Fatal(derr)
		}
		if m, ok := v.(*pipelinev1.VersionConflict); ok {
			got = m
		}
	}
	if got == nil || got.CurrentVersion != "42" || got.Kind != "pipeline" {
		t.Fatalf("VersionConflict detail = %v", got)
	}
}

// expected_version is required, and a version this API gave out.
func TestRequiredVersion(t *testing.T) {
	var cerr *connect.Error
	if _, err := requiredVersion(""); !errors.As(err, &cerr) || cerr.Code() != connect.CodeInvalidArgument {
		t.Errorf("empty: err = %v, want INVALID_ARGUMENT", err)
	}
	if pre, err := requiredVersion("0"); err != nil || !pre.Set() || pre.Version() != 0 {
		t.Errorf("0: %v, %v", pre, err)
	}
	if pre, err := requiredVersion("17"); err != nil || pre.Version() != 17 {
		t.Errorf("17: %v, %v", pre, err)
	}
	for _, bad := range []string{"x", "-1", "1.5", " 1"} {
		if _, err := requiredVersion(bad); !errors.As(err, &cerr) || cerr.Code() != connect.CodeInvalidArgument {
			t.Errorf("%q: err = %v, want INVALID_ARGUMENT", bad, err)
		}
	}
}
