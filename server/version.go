package server

import (
	"errors"
	"strconv"

	"connectrpc.com/connect"

	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// Resource versions on the wire (workspace/resource_version.go): the
// resource messages' version and the requests' expected_version are the
// decimal form of workspace's int64, documented as opaque so that the form
// can change without a new field.

// versionToPB is a resource's version as the API shows it.
func versionToPB(v int64) string { return strconv.FormatInt(v, 10) }

// expectedVersion reads a request's expected_version: empty checks nothing.
func expectedVersion(s string) (workspace.Precondition, error) {
	if s == "" {
		return workspace.Precondition{}, nil
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v < 0 {
		return workspace.Precondition{}, connect.NewError(connect.CodeInvalidArgument,
			errors.New("expected_version is not a version this API gave out: send back a resource's version as read, or nothing"))
	}
	return workspace.IfVersion(v), nil
}

// versionConflictError is the ABORTED of a write refused as stale, with the
// current version in a VersionConflict detail.
func versionConflictError(err error, conflict *workspace.ErrVersionConflict) error {
	cerr := connect.NewError(connect.CodeAborted, err)
	detail, derr := connect.NewErrorDetail(&pipelinev1.VersionConflict{
		CurrentVersion: versionToPB(conflict.Current),
		Kind:           conflict.Kind,
	})
	if derr == nil {
		cerr.AddDetail(detail)
	}
	return cerr
}
