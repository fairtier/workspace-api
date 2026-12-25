package workspace

import (
	"errors"
	"strings"
)

// ErrResourceInUse is what deleting a pipeline or a transformation that
// something still names returns, through *ErrInUse: a delete never leaves a
// dangling reference (workspace as code, "Identity in files"). It is refused,
// from the API and from git alike, until the dependants no longer name it.
var ErrResourceInUse = errors.New("still in use")

// ErrInUse names what refers to the resource being deleted, by name: the
// workflows with a step that runs it, and the transformations triggered after
// it (a pipeline only). Its message is the user's: "used by workflow nightly;
// remove it there first".
type ErrInUse struct {
	Workflows       []string
	Transformations []string
}

func (e *ErrInUse) Error() string {
	return "used by " + e.Dependants() + "; remove it there first"
}

// Is makes errors.Is(err, ErrResourceInUse) hold.
func (e *ErrInUse) Is(target error) bool { return target == ErrResourceInUse }

// Dependants words the dependants: "workflows a, b and transformation c".
func (e *ErrInUse) Dependants() string {
	var parts []string
	if p := namedList("workflow", "workflows", e.Workflows); p != "" {
		parts = append(parts, p)
	}
	if p := namedList("transformation", "transformations", e.Transformations); p != "" {
		parts = append(parts, p)
	}
	return strings.Join(parts, " and ")
}

func namedList(one, many string, names []string) string {
	switch len(names) {
	case 0:
		return ""
	case 1:
		return one + " " + names[0]
	default:
		return many + " " + strings.Join(names, ", ")
	}
}
