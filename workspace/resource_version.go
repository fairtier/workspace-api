package workspace

import (
	"errors"
	"fmt"
)

// Resource versions (workspace as code, step 2; migration 000024).
//
// Pipelines, transformations, workflows, connections and warehouses each
// carry a Version that moves on every change to the resource, whoever makes
// it: an API save, an adopted git edit, a connection attached by name, a
// commit to a box-managed .credentials.age file (credentials_external_sha). A
// trigger moves it, not the code that writes, so a new writer cannot forget
// to. Versions come from one sequence, so one is never handed out twice, not
// even to a resource made again under a deleted one's name.
//
// An update or delete may name the version it was made against (an
// IfVersion Precondition, the wire's etag): a resource that has moved on is
// refused with *ErrVersionConflict and nothing is written. The check is in
// the write's own SQL (or under the row lock the write takes), so it holds
// against every writer, not only those under HoldSaves. A write that names no
// version is not checked, as before step 2, until the published file format
// (step 8) makes it required.
//
// The version is not in the files: a file's own version is its blob SHA,
// which a git client already checks, and a server-made number in a file
// would make every save rewrite it.

// Precondition is the version a write was made against. The zero value
// checks nothing.
type Precondition struct {
	version int64
	set     bool
}

// IfVersion makes a write conditional on the resource being at version v.
// Zero is the version of a warehouse that never had a display name of its
// own (no row): no stored version is zero.
func IfVersion(v int64) Precondition { return Precondition{version: v, set: true} }

// Set reports whether the write names a version.
func (p Precondition) Set() bool { return p.set }

// Version is the version the write names; meaningful only when Set.
func (p Precondition) Version() int64 { return p.version }

// Check refuses a write against a resource of the given kind now at current.
func (p Precondition) Check(kind string, current int64) error {
	if !p.set || p.version == current {
		return nil
	}
	return &ErrVersionConflict{Kind: kind, Current: current}
}

// ErrResourceChanged matches every *ErrVersionConflict.
var ErrResourceChanged = errors.New("the resource changed since it was read")

// ErrVersionConflict refuses an update or delete made against a version the
// resource is no longer at: someone else (a person, a token, a git push)
// changed it since the caller read it. Read it again and redo the change.
type ErrVersionConflict struct {
	// Kind is the resource kind: "pipeline", "transformation", "workflow",
	// "connection", "warehouse", "lakekeeper_user", "oauth_client" or
	// "push_mirror".
	Kind string
	// Current is the version the resource is at now.
	Current int64
}

func (e *ErrVersionConflict) Error() string {
	return fmt.Sprintf("this %s was changed since it was read: read it again and redo the change", e.Kind)
}

func (e *ErrVersionConflict) Is(target error) bool { return target == ErrResourceChanged }
