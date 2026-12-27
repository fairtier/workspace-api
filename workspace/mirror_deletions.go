package workspace

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// Deletions from git (workspace as code, step 7). On the box (Importer
// wired), a rendered definition file that is gone from its repo — not moved,
// not on an empty listing — deletes its resource: a pipeline is archived (its
// run history and load state kept; the file coming back un-archives it), a
// transformation or a workflow is deleted. Four things stop a deletion:
//
//   - The mass-deletion guard. massDeletionFiles or more definition files of
//     one repository missing at once hold every one of them (persisted on
//     the render row) until each file is back or its resource is deleted in
//     the Console. Counted per repository, not per kind: the
//     transformations repo holds transformations/ and workflows/, and one
//     bad merge or reset drops files of both, so one missing transformation
//     file and one missing workflow file are two. The pipelines repo counts
//     its pipelines/*.yaml only; a .credentials.age is not a second file.
//   - A reference. A pipeline a workflow step or a transformation's trigger
//     names, or a transformation a workflow step names, is not deleted
//     (ErrInUse); the user is told once per set of dependants, and the
//     deletion is tried again on every pass, so a commit that removes the
//     reference too goes through once that edit is adopted.
//   - A refused move (pipelines). An untracked file carrying the pipeline's
//     dlt_name is its file moved, by a move the restore pass refused; the
//     deletion is refused as a reference's is, until that file is fixed
//     (the move completes) or removed (pipelinemirror_delete.go). A refused
//     move is no missing file: it is sorted out before the guard, which
//     neither counts nor holds it, so it stays refused and its old file is
//     not written back however many other files go missing.
//   - A save of that same resource, which is newer intent (savedResource).
//
// A single missing file goes through at once. A tree listing cannot tell a
// force-push that drops one file from a `git rm`, and that is acceptable
// here: a pipeline is only archived, and its file coming back brings it back
// with its history and load state; a transformation's whole definition is
// its file, which git history keeps; and anything larger than one file is
// held by the guard. (Whether the box's Gitea refuses force-pushes to the
// default branch is still open in the plan.)
//
// A file present but invalid is never a deletion: the resource keeps its
// last good state and the refused blob is recorded instead. While a deletion
// is refused for a reference or a refused move, no converge writes the file
// back (that would undo the commit that removed it) unless the resource
// itself is being saved or the importer is off. A held file is written back by the next converge
// of its kind, which releases the hold: a mass deletion is treated as an
// accident to repair, like the reset it usually is.

// massDeletionFiles is how many definition files of one repository may not
// vanish in one pass: at this many or more missing files (held ones
// included), none of their resources is deleted. One removed file is the
// normal way to delete a resource from git.
const massDeletionFiles = 2

// savedResource is the resource whose API save is converging the repo. The
// adopt pass inside that converge leaves it alone — no edit, no deletion, no
// import of its file — because the save is newer intent than the commit,
// and the converge overwrites the file and says so as it always has. For a
// delete it is the resource just deleted, whose file is still in the tree
// until the converge removes it: without this the pass would bring it back.
type savedResource struct {
	plane string // planePipelines, planeTransformations or planeWorkflows
	id    string
	name  string
}

type savedResourceKey struct{}

func withSavedResource(ctx context.Context, plane, id, name string) context.Context {
	return context.WithValue(ctx, savedResourceKey{}, savedResource{plane: plane, id: id, name: name})
}

// savedOf is the resource of the plane being saved, if any.
func savedOf(ctx context.Context, plane string) (savedResource, bool) {
	s, ok := ctx.Value(savedResourceKey{}).(savedResource)
	if !ok || s.plane != plane {
		return savedResource{}, false
	}
	return s, true
}

// isSavedResource reports whether id is the resource of plane being saved.
func isSavedResource(ctx context.Context, plane, id string) bool {
	s, ok := savedOf(ctx, plane)
	return ok && s.id == id
}

// waitsOnReference reports whether a converge must leave a missing file
// missing: its deletion from git is refused, for a reference or a refused
// move (refused), and the resource is not the one being saved, which is
// newer intent. Only with
// the importer wired (importing): with WORKSPACE_IMPORT_FROM_REPO off
// no pass re-reads the flag, so the database wins and the file comes back.
func waitsOnReference(ctx context.Context, importing bool, plane, id string, refused bool) bool {
	return importing && refused && !isSavedResource(ctx, plane, id)
}

// missingFile is a rendered definition file the tree no longer has.
type missingFile struct {
	id, path string
	held     bool
}

// filesToHold decides the guard for one kind: the own missing files not yet
// held are held when, counted with every other missing definition file of
// the same repository (held or not, any kind), massDeletionFiles or more are
// missing. Nil means the fresh files may be deleted.
func filesToHold(own []missingFile, others int) []missingFile {
	var fresh []missingFile
	for _, f := range own {
		if !f.held {
			fresh = append(fresh, f)
		}
	}
	if len(fresh) == 0 || len(own)+others < massDeletionFiles {
		return nil
	}
	return fresh
}

// heldPaths is the sorted paths of the held files among missing, joined for
// a notification and its dedupe key.
func heldPaths(missing []missingFile, held map[string]bool) []string {
	var out []string
	for _, f := range missing {
		if held[f.id] {
			out = append(out, f.path)
		}
	}
	slices.Sort(out)
	return out
}

// otherMissing counts the rendered files of another kind in the same repo
// that the tree no longer has.
func otherMissing(paths []string, tree map[string]string) int {
	n := 0
	for _, p := range paths {
		if _, ok := tree[p]; !ok {
			n++
		}
	}
	return n
}

// refusedDeletionKey is the dedupe key of a refused deletion's notification:
// a new set of dependants is reported again.
func refusedDeletionKey(inUse *ErrInUse) string {
	return strings.Join(inUse.Slugs(DependantWorkflow), ",") + "|" + strings.Join(inUse.Slugs(DependantTransformation), ",")
}

// filesMissing words a count of missing files: "1 workflow file is",
// "2 workflow files are".
func filesMissing(n int, kind string) string {
	if n == 1 {
		return "1 " + kind + " file is"
	}
	return strconv.Itoa(n) + " " + kind + " files are"
}

// RepoFileState is what the adopt pass last made of a resource's definition
// file, for the read surfaces: the blob of a commit it refused to apply
// (empty when none), and whether the file is gone while the resource is kept
// (a held or refused deletion), and whether it waits on a reference rather
// than the mass-deletion guard.
type RepoFileState struct {
	RefusedBlobSHA  string
	DeletionPending bool
	// DeletionRefused: the deletion is refused for a reference (ErrInUse) or,
	// a pipeline's, for a refused move.
	// A held file is never reference-checked (the guard comes first), and a
	// hold rewrites the row as held and not refused; the !DeletionHeld in
	// the readers is only defensive.
	DeletionRefused bool
}

// PipelineDefinitionRenderReader reads the pipeline render bookkeeping.
type PipelineDefinitionRenderReader interface {
	GetPipelineDefinitionRenders(ctx context.Context, customerSlug string) (map[PipelineID]PipelineDefinitionRender, error)
}

// withPipelineRepoFiles fills RepoFile on pipelines from the render rows. A
// nil reader leaves them empty.
func withPipelineRepoFiles(ctx context.Context, r PipelineDefinitionRenderReader, slug string, pipelines []Pipeline) error {
	if r == nil || len(pipelines) == 0 {
		return nil
	}
	rows, err := r.GetPipelineDefinitionRenders(ctx, slug)
	if err != nil {
		return fmt.Errorf("get definition renders: %w", err)
	}
	for i := range pipelines {
		if row, ok := rows[pipelines[i].ID]; ok {
			pipelines[i].RepoFile = RepoFileState{RefusedBlobSHA: row.RefusedBlobSHA, DeletionPending: row.DeletionPending(), DeletionRefused: row.DeletionRefused && !row.DeletionHeld}
		}
	}
	return nil
}

func withTransformationRepoFiles(ctx context.Context, r TransformationDefinitionRenderReader, slug string, transformations []Transformation) error {
	if r == nil || len(transformations) == 0 {
		return nil
	}
	rows, err := r.GetTransformationDefinitionRenders(ctx, slug)
	if err != nil {
		return fmt.Errorf("get transformation definition renders: %w", err)
	}
	for i := range transformations {
		if row, ok := rows[transformations[i].ID]; ok {
			transformations[i].RepoFile = RepoFileState{RefusedBlobSHA: row.RefusedBlobSHA, DeletionPending: row.DeletionPending(), DeletionRefused: row.DeletionRefused && !row.DeletionHeld}
		}
	}
	return nil
}

func withWorkflowRepoFiles(ctx context.Context, r WorkflowDefinitionRenderReader, slug string, workflows []Workflow) error {
	if r == nil || len(workflows) == 0 {
		return nil
	}
	rows, err := r.GetWorkflowDefinitionRenders(ctx, slug)
	if err != nil {
		return fmt.Errorf("get workflow definition renders: %w", err)
	}
	for i := range workflows {
		if row, ok := rows[workflows[i].ID]; ok {
			workflows[i].RepoFile = RepoFileState{RefusedBlobSHA: row.RefusedBlobSHA, DeletionPending: row.DeletionHeld}
		}
	}
	return nil
}

// pendingDisplayNames: the display name an import could not take yet, held
// by another resource of its kind when the file was imported (typically the
// one whose file a move removed in the same commit, deleted only after the
// import), is kept on the imported resource's render row
// (PendingDisplayName, migration 000023), so a restart does not lose it. The
// resource shows its name until then, and its file keeps saying the display
// name it asked for (withPendingDisplayNames). The deletion pass gives it out
// once it is free, quietly: the file already says so. When the holder is not
// on its way out (its deletion neither held nor refused), the name is taken
// for good: the user is told once, the wait ends, and the next render writes
// the resource's name as its display name. Used under HoldSaves only.
