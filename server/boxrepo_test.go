package server

import (
	"fmt"
	"testing"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/workspace"
)

func TestBoxRepoErrorCodes(t *testing.T) {
	for err, want := range map[error]connect.Code{
		fmt.Errorf("%w: gitea GET …: status 404", workspace.ErrRepoFileNotFound): connect.CodeNotFound,
		workspace.ErrRepoFileChanged:          connect.CodeAborted,
		workspace.ErrBoxRepoUnavailable:       connect.CodeFailedPrecondition,
		fmt.Errorf("gitea GET …: status 500"): connect.CodeInternal,
	} {
		if got := connect.CodeOf(boxRepoError(err)); got != want {
			t.Errorf("boxRepoError(%v) = %v, want %v", err, got, want)
		}
	}
}

// A pipeline definition file's write may name a version; one that does not
// parse is refused, and a stale one maps to ABORTED.
func TestBoxRepoPutFileVersion(t *testing.T) {
	if pre, err := optionalVersion(""); err != nil || pre.Set() {
		t.Errorf(`optionalVersion("") = %+v, %v`, pre, err)
	}
	if pre, err := optionalVersion("7"); err != nil || !pre.Set() || pre.Version() != 7 {
		t.Errorf(`optionalVersion("7") = %+v, %v`, pre, err)
	}
	if _, err := optionalVersion("seven"); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf(`optionalVersion("seven") = %v`, err)
	}
	if got := connect.CodeOf(boxRepoError(&workspace.ErrVersionConflict{Kind: "pipeline", Current: 8})); got != connect.CodeAborted {
		t.Errorf("a version conflict maps to %v", got)
	}
	if got := connect.CodeOf(boxRepoError(&workspace.ErrInvalidSourceConfig{Field: "content", Msg: "no"})); got != connect.CodeInvalidArgument {
		t.Errorf("a refused file maps to %v", got)
	}
}
