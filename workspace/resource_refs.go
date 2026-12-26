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

// DependantKind is the kind of resource that names a pipeline or a
// transformation. Its values are the wire's (pipeline.v1.Dependant.kind).
type DependantKind string

const (
	// DependantWorkflow is a workflow with a step that runs the resource.
	DependantWorkflow DependantKind = "workflow"
	// DependantTransformation is a transformation set to run after the
	// pipeline (trigger_after_pipeline_id).
	DependantTransformation DependantKind = "transformation"
	// DependantLakekeeperUser is a catalog service account granted a role
	// on the warehouse being deleted.
	DependantLakekeeperUser DependantKind = "lakekeeper_user"
)

// Dependant is one resource that still names a pipeline or a transformation:
// what a delete of it would leave dangling. Slug is its immutable name (the
// file stem), DisplayName the label a person sees.
type Dependant struct {
	Kind        DependantKind
	ID          string
	Slug        string
	DisplayName string
}

// ErrInUse names what refers to the resource being deleted: the workflows
// with a step that runs it, and the transformations triggered after it (a
// pipeline only), sorted by kind and slug. Its message is the user's: "used
// by workflow nightly; remove it there first"; the API attaches the
// dependants as a structured detail (pipeline.v1.InUse) as well.
//
// The dependants are read by the same query whether a delete is refused or a
// client asks beforehand (PipelineRepository.PipelineDependants,
// TransformationRepository.TransformationDependants).
type ErrInUse struct {
	Dependants []Dependant
}

func (e *ErrInUse) Error() string {
	return "used by " + e.Wording() + "; remove it there first"
}

// Is makes errors.Is(err, ErrResourceInUse) hold.
func (e *ErrInUse) Is(target error) bool { return target == ErrResourceInUse }

// Slugs lists the slugs of the dependants of one kind, in order.
func (e *ErrInUse) Slugs(kind DependantKind) []string {
	var out []string
	for _, d := range e.Dependants {
		if d.Kind == kind {
			out = append(out, d.Slug)
		}
	}
	return out
}

// Wording words the dependants by slug: "workflows a, b and transformation c".
func (e *ErrInUse) Wording() string {
	var parts []string
	if p := namedList("workflow", "workflows", e.Slugs(DependantWorkflow)); p != "" {
		parts = append(parts, p)
	}
	if p := namedList("transformation", "transformations", e.Slugs(DependantTransformation)); p != "" {
		parts = append(parts, p)
	}
	if p := namedList("catalog service account", "catalog service accounts", e.Slugs(DependantLakekeeperUser)); p != "" {
		parts = append(parts, p)
	}
	return strings.Join(parts, " and ")
}

// InUse is the refusal for a set of dependants: nil for none, so that a
// delete can return it as is.
func InUse(dependants []Dependant) error {
	if len(dependants) == 0 {
		return nil
	}
	return &ErrInUse{Dependants: dependants}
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
