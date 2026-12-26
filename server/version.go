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

// requiredVersion reads a request's expected_version, which every update
// and delete must send (workspace as code, step 8): pipelines,
// transformations, workflows, connections and warehouses since 0.65.0 (the
// Console since 0.30.0 and the MCP tools, which read before they write, send
// it); the push mirror, the OAuth client and the catalog service accounts
// since 0.67.0 (the Console since 0.31.0; no MCP tool writes them).
func requiredVersion(s string) (workspace.Precondition, error) {
	if s == "" {
		return workspace.Precondition{}, connect.NewError(connect.CodeInvalidArgument,
			errors.New("expected_version is required: send the version the resource had when you read it (its version field), so a change made since is refused rather than overwritten"))
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v < 0 {
		return workspace.Precondition{}, connect.NewError(connect.CodeInvalidArgument,
			errors.New("expected_version is not a version this API gave out: send back a resource's version as read"))
	}
	return workspace.IfVersion(v), nil
}

// optionalVersion is requiredVersion for a request whose expected_version
// may be left out: a pipeline definition file's write (BoxRepoService.PutFile),
// whose blob sha already guards the file.
func optionalVersion(s string) (workspace.Precondition, error) {
	if s == "" {
		return workspace.Precondition{}, nil
	}
	return requiredVersion(s)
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
