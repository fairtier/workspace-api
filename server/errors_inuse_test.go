package server

import (
	"errors"
	"testing"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/workspace"
)

// A delete refused because something still names the resource is
// FailedPrecondition, with the user's message as is: the Console shows it.
func TestDomainError_InUse(t *testing.T) {
	err := domainError(&workspace.ErrInUse{Workflows: []string{"nightly"}})
	var cerr *connect.Error
	if !errors.As(err, &cerr) || cerr.Code() != connect.CodeFailedPrecondition {
		t.Fatalf("code = %v", err)
	}
	if cerr.Message() != "used by workflow nightly; remove it there first" {
		t.Errorf("message = %q", cerr.Message())
	}
}
