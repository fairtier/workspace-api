package server

import (
	"errors"
	"fmt"
	"testing"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/workspace"
)

// A member's change to a service account is PERMISSION_DENIED, which the
// Console shows as the server's refusal; a directory that cannot be asked
// is UNAVAILABLE. A name the identity provider already holds is
// ALREADY_EXISTS.
func TestDomainError_ServiceAccountNotAdmin(t *testing.T) {
	for err, want := range map[error]connect.Code{
		workspace.ErrServiceAccountNotAdmin:                                                   connect.CodePermissionDenied,
		fmt.Errorf("%w: %w", workspace.ErrMembersUnavailable, workspace.ErrNoMemberDirectory): connect.CodeUnavailable,
		workspace.ErrServiceAccountNameTaken:                                                  connect.CodeAlreadyExists,
	} {
		var cerr *connect.Error
		if !errors.As(domainError(err), &cerr) || cerr.Code() != want {
			t.Errorf("domainError(%v) = %v, want %v", err, domainError(err), want)
		}
	}
}
