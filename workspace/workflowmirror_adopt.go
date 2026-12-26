package workspace

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// The workflow adopt pass: the pull half of workflows-as-files. Strictly
// read-only toward the repo; it writes only rows.
//
// Per workflows/*.yaml file:
//   - a rendered file with a foreign commit (blob sha differs from the last
//     render) → parsed strictly, its step keys resolved, and validated with
//     the API's own validator; valid → the row adopts it ("updated from your
//     repo"), anything else → the row is left alone and the user is notified
//     once per commit. The next Console save still overwrites, as for
//     transformations.
//   - a file with no render row → a new workflow (Importer only, i.e. on the
//     box), named by the file's stem: created with the file's id: when it
//     carries one no workflow has (a file from before release B of workspace
//     as code), else with a fresh one. The path is the identity, so a file
//     moved or copied from another workflow's path is a new workflow, and a
//     move is a create and a delete (since release B; the run history goes with
//     the deleted one). Refused files are reported once per commit.
//   - a rendered file that is gone → the workflow is deleted (Importer
//     only). Never on an empty repo listing, which is a
//     reset or unreadable repo rather than anyone's intent, and never when
//     massDeletionFiles or more definition files of the repo (workflows and
//     transformations alike) are gone at once: that is far more often a bad
//     merge, a reset branch or an agent's sweeping edit than a decision, and
//     each deletion takes run history with it. The pass then deletes nothing
//     and says so once, and keeps holding each of those workflows
//     (persisted) until its file is back or it is deleted in the Console;
//     deleting several workflows on purpose is the Console's job, or one
//     file per sweep. See mirror_deletions.go, shared with the pipeline and
//     transformation passes.
//
// A workflow is pure configuration — no credentials, no data, only
// references — so on the box, where the repo is the source of truth, a file
// in git is allowed to be the whole of it. Deleting the file deletes the
// workflow's run history with it, exactly as DeleteWorkflow does. Nothing
// references a workflow, so no deletion of one is ever refused.
//
// Loop safety: every write the mirror makes, and every commit this pass
// adopts, is recorded as the row's blob sha, so the next pass sees nothing
// foreign. A re-render after an adoption (the file normalised to the
// rendered form) is the mirror's own write and raises no drift.

// AdoptCustomer runs one workflow adopt pass for a customer, deletions
// included. Run it after the pipeline and transformation passes of the same
// sweep: a step can only resolve against targets that exist.
func (m *WorkflowMirror) AdoptCustomer(ctx context.Context, customerSlug string) (err error) {
	ctx, span := tracer.Start(ctx, "WorkflowMirror.AdoptCustomer", trace.WithAttributes(
		attrSlug.String(customerSlug),
		attrRepoPlane.String(planeWorkflows),
	))
	defer func() { endSpan(span, err) }()

	// Under the lock of the API's saves, as the other two passes: a
	// workflow save's converge can't fall between the reads and the writes.
	ctx, unlock := m.Schemas.HoldSaves(ctx)
	defer unlock()
	if err := m.adoptChanges(ctx, customerSlug); err != nil {
		return err
	}
	return m.adoptDeletions(ctx, customerSlug)
}

// adoptChanges is the pass without deletions: imports and edits. The caller
// holds HoldSaves.
func (m *WorkflowMirror) adoptChanges(ctx context.Context, customerSlug string) error {
	client, _, ok, err := boxMirrorClientFor(ctx, m.Workspaces, m.Credentials, m.NewClient, customerSlug, m.Logger)
	if err != nil || !ok || m.DefinitionRenders == nil {
		return err // no bookkeeping — cannot tell foreign commits apart
	}
	st, err := m.loadAdoptState(ctx, client, customerSlug)
	if err != nil {
		return err
	}
	trace.SpanFromContext(ctx).SetAttributes(
		attribute.Int("workspace.repo.definition_files", len(st.yamlTree)),
		attribute.Int("workspace.workflows", len(st.workflows)),
	)

	if err := m.adoptUntracked(ctx, client, customerSlug, st); err != nil {
		return err
	}
	for i := range st.workflows {
		w := &st.workflows[i]
		if st.isSaved(w.ID) {
			continue
		}
		if err := m.adoptTracked(ctx, client, w, st); err != nil {
			return err
		}
	}
	return nil
}

// adoptDeletions deletes the workflows whose rendered file is gone, behind
// the mass-deletion guard (Importer only). The caller holds HoldSaves.
func (m *WorkflowMirror) adoptDeletions(ctx context.Context, customerSlug string) error {
	if m.Importer == nil || m.DefinitionRenders == nil {
		return nil
	}
	client, _, ok, err := boxMirrorClientFor(ctx, m.Workspaces, m.Credentials, m.NewClient, customerSlug, m.Logger)
	if err != nil || !ok {
		return err
	}
	st, err := m.loadAdoptState(ctx, client, customerSlug)
	if err != nil {
		return err
	}
	if err := m.guardMassDeletion(ctx, customerSlug, st); err != nil {
		return err
	}
	if err := m.deleteMissing(ctx, st); err != nil {
		return err
	}
	return m.applyPendingDisplayNames(ctx, customerSlug)
}

// applyPendingDisplayNames gives each imported workflow waiting for its
// file's display name that name, once no other workflow holds it. One whose
// holder is not on its way out (its file is in the repo, or the deletions
// just kept it) is reported once and stops waiting.
func (m *WorkflowMirror) applyPendingDisplayNames(ctx context.Context, customerSlug string) error {
	rows, err := m.DefinitionRenders.GetWorkflowDefinitionRenders(ctx, customerSlug)
	if err != nil {
		return fmt.Errorf("get workflow definition renders: %w", err)
	}
	for id, row := range rows {
		if row.PendingDisplayName == "" {
			continue
		}
		if err := m.applyPendingDisplayName(ctx, customerSlug, id, row.PendingDisplayName, rows); err != nil {
			return err
		}
	}
	return nil
}

func (m *WorkflowMirror) applyPendingDisplayName(ctx context.Context, customerSlug string, id WorkflowID, display string, rows map[WorkflowID]WorkflowDefinitionRender) error {
	w, err := m.Workflows.GetWorkflow(ctx, id)
	if errors.Is(err, ErrWorkflowNotFound) {
		return nil // the row goes with it
	}
	if err != nil {
		return fmt.Errorf("get workflow %s: %w", id, err)
	}
	if w.DisplayName != w.Name {
		m.setPendingDisplayName(ctx, id, "") // renamed since, in the Console or the file
		return nil
	}
	w.DisplayName, w.UpdatedAt = display, time.Now()
	err = m.Workflows.UpdateWorkflow(ctx, w)
	if errors.Is(err, ErrWorkflowAlreadyExists) {
		return m.displayNameStillHeld(ctx, customerSlug, w, display, rows)
	}
	if err != nil {
		return fmt.Errorf("give %s its display name: %w", id, err)
	}
	m.setPendingDisplayName(ctx, id, "")
	return nil
}

// displayNameStillHeld waits for a holder whose deletion is held, and
// otherwise tells the user the display name is taken and stops waiting: the
// next render writes the workflow's name into its file.
func (m *WorkflowMirror) displayNameStillHeld(ctx context.Context, customerSlug string, w *Workflow, display string, rows map[WorkflowID]WorkflowDefinitionRender) error {
	all, err := m.Workflows.ListWorkflowsByCustomer(ctx, customerSlug)
	if err != nil {
		return fmt.Errorf("list workflows: %w", err)
	}
	holder := ""
	for _, o := range all {
		if o.ID != w.ID && o.DisplayName == display {
			if rows[o.ID].DeletionHeld {
				return nil // on its way out: the next pass tries again
			}
			holder = o.Name
		}
	}
	if holder == "" {
		return nil // freed since the update: the next pass takes it
	}
	m.setPendingDisplayName(ctx, w.ID, "")
	m.notify(ctx, customerSlug, "Workflow display name already taken",
		fmt.Sprintf("%s asks for the display name %q, which the workflow %s already has, so it shows its name %s instead. Give one of them another display name, in the Console or in its file.",
			workflowsDir+w.Name+".yaml", display, holder, w.Name),
		workflowLink(w.ID))
	return nil
}

// setPendingDisplayName records the display name w waits for, or clears it
// with "". Best-effort, like TransformationMirror.setPendingDisplayName.
func (m *WorkflowMirror) setPendingDisplayName(ctx context.Context, id WorkflowID, display string) {
	if m.DefinitionRenders == nil {
		return
	}
	if err := m.DefinitionRenders.SetWorkflowPendingDisplayName(ctx, id, display); err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "record pending workflow display name", "workflow", id, "err", err)
	}
}

// deleteMissing deletes the workflows whose file is gone and not held.
func (m *WorkflowMirror) deleteMissing(ctx context.Context, st *workflowAdoptState) error {
	for i := range st.workflows {
		w := &st.workflows[i]
		row, tracked := st.renders[w.ID]
		if !tracked || st.isSaved(w.ID) {
			continue
		}
		if _, inTree := st.yamlTree[row.Path]; !inTree {
			if err := m.adoptDeletion(ctx, w, row.Path, st); err != nil {
				return err
			}
		}
	}
	return nil
}

// workflowAdoptState is the snapshot one adopt pass works from.
type workflowAdoptState struct {
	// client is the repo the pass reads, for the audit trail's commit list.
	client    RepoFileClient
	workflows []Workflow
	byID      map[WorkflowID]*Workflow
	renders   map[WorkflowID]WorkflowDefinitionRender
	tracked   map[string]WorkflowID // render path → workflow
	yamlTree  map[string]string
	// transformationTree is the repo's transformations/*.yaml, for the
	// mass-deletion guard, which counts both kinds of the one repo.
	transformationTree map[string]string
	// repoEmpty is a listing with no files at all: a reset or unreadable
	// repo, never a reason to delete anything.
	repoEmpty bool
	// held are the workflows whose missing file is held (guardMassDeletion):
	// like repoEmpty, never deleted.
	held map[WorkflowID]bool
	keys *workflowTargetKeys
	// saved is the workflow whose save runs this pass, if any.
	saved savedResource
	// savedMissing is 1 when the saved workflow's own file is gone: it is
	// not deleted, but it still counts toward the mass-deletion guard.
	savedMissing int
}

func (st *workflowAdoptState) isSaved(id WorkflowID) bool {
	return st.saved.id != "" && st.saved.id == string(id)
}

func (m *WorkflowMirror) loadAdoptState(ctx context.Context, client RepoFileClient, customerSlug string) (*workflowAdoptState, error) {
	tree, err := client.ListTree(ctx, transformationsRepo)
	if err != nil {
		return nil, fmt.Errorf("list %s tree: %w", transformationsRepo, err)
	}
	st := &workflowAdoptState{client: client, yamlTree: workflowTreeYAML(tree), transformationTree: transformationTreeYAML(tree), repoEmpty: len(tree) == 0}
	st.saved, _ = savedOf(ctx, planeWorkflows)
	if st.keys, err = m.loadTargetKeys(ctx, customerSlug); err != nil {
		return nil, err
	}
	if st.workflows, err = m.Workflows.ListWorkflowsByCustomer(ctx, customerSlug); err != nil {
		return nil, fmt.Errorf("list workflows: %w", err)
	}
	if st.renders, err = m.DefinitionRenders.GetWorkflowDefinitionRenders(ctx, customerSlug); err != nil {
		return nil, fmt.Errorf("get definition renders: %w", err)
	}
	st.byID = make(map[WorkflowID]*Workflow, len(st.workflows))
	for i := range st.workflows {
		st.byID[st.workflows[i].ID] = &st.workflows[i]
	}
	st.tracked = make(map[string]WorkflowID, len(st.renders))
	for id, r := range st.renders {
		st.tracked[r.Path] = id
	}
	return st, nil
}

// adoptUntracked handles every file no render row points at: (box only) new
// workflows.
func (m *WorkflowMirror) adoptUntracked(ctx context.Context, client RepoFileClient, customerSlug string, st *workflowAdoptState) error {
	if m.Importer == nil {
		return nil
	}
	for _, filePath := range sortedPaths(st.yamlTree) {
		if _, ok := st.tracked[filePath]; ok {
			continue
		}
		if st.saved.name != "" && filePath == workflowsDir+st.saved.name+".yaml" {
			continue // the saved workflow's own file: its converge writes or removes it
		}
		if err := m.adoptUntrackedFile(ctx, client, customerSlug, filePath, st); err != nil {
			return err
		}
	}
	return nil
}

// adoptUntrackedFile handles one file no render row points at.
func (m *WorkflowMirror) adoptUntrackedFile(ctx context.Context, client RepoFileClient, customerSlug, filePath string, st *workflowAdoptState) error {
	blobSHA := st.yamlTree[filePath]
	content, _, err := client.GetContents(ctx, transformationsRepo, filePath)
	if err != nil {
		return fmt.Errorf("get %s: %w", filePath, err)
	}
	f, reason := parseWorkflowFile(content)
	if f == nil {
		m.refuseFile(ctx, customerSlug, filePath, blobSHA, reason)
		return nil
	}
	if f.ID != "" && st.isSaved(WorkflowID(f.ID)) {
		return nil // a copy of the saved workflow's file: the save is newer intent
	}
	return m.importFile(ctx, customerSlug, filePath, blobSHA, f, st)
}

// importFile creates a workflow from a new file (box only), named by the
// file's stem.
func (m *WorkflowMirror) importFile(ctx context.Context, customerSlug, filePath, blobSHA string, f *workflowFile, st *workflowAdoptState) error {
	name := fileStem(workflowsDir, filePath)
	if reason := importableWorkflowName(name, st); reason != "" {
		m.refuseFile(ctx, customerSlug, filePath, blobSHA, reason)
		return nil
	} else if st.nameTaken(name) {
		return nil // that workflow's own file, without render bookkeeping
	}
	id, ok := st.importID(f)
	if !ok {
		m.refuseFile(ctx, customerSlug, filePath, blobSHA, "its id is not a UUID (leave the id line out of a new workflow; one is assigned)")
		return nil
	}
	w, reason, err := m.workflowFromFile(ctx, f, id, name, name, customerSlug, st.keys)
	if err != nil {
		return err
	}
	if w == nil {
		m.refuseFile(ctx, customerSlug, filePath, blobSHA, reason)
		return nil
	}
	wanted := st.takeDisplayName(w, name)
	w.CreatedAt = time.Now()
	w.UpdatedAt = w.CreatedAt
	ev, err := beginGitChange(ctx, st.client, customerSlug, gitImport, transformationsRepo, filePath, string(id), blobSHA)
	if err != nil {
		return fmt.Errorf("import %s: %w", filePath, err)
	}
	if err := m.Importer.ImportWorkflow(ctx, w); err != nil {
		if errors.Is(err, ErrWorkflowAlreadyExists) {
			ev.Finish(ctx, AuditInvalid, "already_exists", nil)
			m.refuseFile(ctx, customerSlug, filePath, blobSHA, "another workflow already has that id, name or display name")
			return nil
		}
		finishGitChange(ctx, ev, "", err)
		return fmt.Errorf("import %s: %w", filePath, err)
	}
	finishGitChange(ctx, ev, "", nil)
	recordAdoption(ctx, planeWorkflows, outcomeImported, attrRepoPath.String(filePath), attrWorkflowID.String(string(id)))
	m.recordDefinitionRender(ctx, id, filePath, blobSHA)
	if wanted != "" {
		m.setPendingDisplayName(ctx, id, wanted)
	}
	st.byID[id] = w
	m.notify(ctx, customerSlug, "Workflow added from your repo",
		fmt.Sprintf("%s was added outside the Console; the workflow %q has been created from it.", filePath, w.DisplayName),
		workflowLink(id))
	return nil
}

// importableWorkflowName is why a new file's stem cannot name a new
// workflow, or "". A stem an existing workflow has is refused unless the file
// is that workflow's own (the workflow has no render row yet), which the
// caller then skips.
func importableWorkflowName(name string, st *workflowAdoptState) string {
	if name == "" {
		return nestedFileMsg("workflow", workflowsDir)
	}
	if !ValidResourceName(name) {
		return "the file name is not a valid workflow name: rename it to 1 to 63 lowercase letters, digits and '-', starting and ending with a letter or digit"
	}
	for _, other := range st.byID {
		if other.Name != name {
			continue
		}
		if _, tracked := st.renders[other.ID]; !tracked {
			return ""
		}
		return fmt.Sprintf("another workflow already has the name %q", name)
	}
	return ""
}

// importID is the id a new workflow takes from its file: the file's id:
// (files before release B of workspace as code carry one) unless a workflow
// has it, else a fresh one; a file moved or copied from another workflow's
// path is a new workflow. ok is false for an id: that is no UUID.
func (st *workflowAdoptState) importID(f *workflowFile) (WorkflowID, bool) {
	if f.ID != "" && uuid.Validate(f.ID) != nil {
		return "", false
	}
	id := WorkflowID(f.ID)
	if _, taken := st.byID[id]; id == "" || taken {
		id = WorkflowID(uuid.NewString())
	}
	return id, true
}

// takeDisplayName gives a new workflow the name as its display name when
// another workflow holds the file's (display names are unique, as names were
// before migration 000018), and returns the file's, to give out once it is
// free (pendingDisplayNames), or "".
func (st *workflowAdoptState) takeDisplayName(w *Workflow, name string) string {
	if !st.displayNameTaken(w.DisplayName) || w.DisplayName == name {
		return ""
	}
	wanted := w.DisplayName
	w.DisplayName = name
	return wanted
}

func (st *workflowAdoptState) nameTaken(name string) bool {
	for _, w := range st.byID {
		if w.Name == name {
			return true
		}
	}
	return false
}

func (st *workflowAdoptState) displayNameTaken(display string) bool {
	for _, w := range st.byID {
		if w.DisplayName == display {
			return true
		}
	}
	return false
}

// adoptTracked inspects one rendered workflow's file for a foreign commit.
func (m *WorkflowMirror) adoptTracked(ctx context.Context, client RepoFileClient, w *Workflow, st *workflowAdoptState) error {
	row, tracked := st.renders[w.ID]
	if !tracked {
		return nil // never rendered — the next converge bootstraps it
	}
	treeSHA, inTree := st.yamlTree[row.Path]
	if !inTree {
		return nil // adoptDeletions'
	}
	if treeSHA == row.BlobSHA || treeSHA == row.RefusedBlobSHA {
		return nil
	}
	content, _, err := client.GetContents(ctx, transformationsRepo, row.Path)
	if err != nil {
		return fmt.Errorf("get %s: %w", row.Path, err)
	}
	reason, err := m.applyEdit(ctx, client, content, w, st, row.Path, treeSHA)
	if err != nil {
		return err
	}
	if reason != "" {
		m.refuseTracked(ctx, w, row.Path, treeSHA, reason)
		return nil
	}
	recordAdoption(ctx, planeWorkflows, outcomeAdopted, attrRepoPath.String(row.Path), attrWorkflowID.String(string(w.ID)))
	m.recordDefinitionRender(ctx, w.ID, row.Path, treeSHA)
	m.notify(ctx, w.CustomerSlug, "Workflow updated from your repo",
		fmt.Sprintf("%s was edited outside the Console; the change has been applied to the workflow.", row.Path),
		workflowLink(w.ID))
	return nil
}

// applyEdit parses, resolves and validates a rendered file's new content and
// stores it over w. It returns the user-facing reason when the edit cannot
// be taken.
func (m *WorkflowMirror) applyEdit(ctx context.Context, client RepoFileClient, content string, w *Workflow, st *workflowAdoptState, filePath, treeSHA string) (string, error) {
	f, reason := parseWorkflowFile(content)
	if f == nil {
		return reason, nil
	}
	// An id: line (files before release B of workspace as code carry one)
	// is read and ignored: the path names the workflow.
	adopted, reason, err := m.workflowFromFile(ctx, f, w.ID, w.Name, w.DisplayName, w.CustomerSlug, st.keys)
	if err != nil || adopted == nil {
		return reason, err
	}
	ev, err := beginGitChange(ctx, client, w.CustomerSlug, gitAdopt, transformationsRepo, filePath, string(w.ID), treeSHA)
	if err != nil {
		return "", fmt.Errorf("adopt workflow %s: %w", w.ID, err)
	}
	reason, err = m.storeAdopted(ctx, adopted, w)
	switch {
	case reason != "":
		// Refused: the refusal's own event follows.
		ev.Finish(ctx, AuditInvalid, "already_exists", nil)
	default:
		finishGitChange(ctx, ev, "", err)
	}
	return reason, err
}

// storeAdopted writes an adopted definition over the current row. A name
// another workflow holds is a refusal, not an error.
func (m *WorkflowMirror) storeAdopted(ctx context.Context, adopted, current *Workflow) (string, error) {
	adopted.CreatedAt = current.CreatedAt
	adopted.UpdatedAt = time.Now()
	err := m.Workflows.UpdateWorkflow(ctx, adopted)
	if errors.Is(err, ErrWorkflowAlreadyExists) {
		return "another workflow already uses that display name", nil
	}
	if err != nil {
		return "", fmt.Errorf("adopt workflow %s: %w", current.ID, err)
	}
	return "", nil
}

// guardMassDeletion decides which missing files this pass must not delete,
// into st.held. A hold is persisted on the file's render row and lasts until
// the file is back at its path (or rendered or adopted again, which rewrites
// the row) or the workflow is deleted in the Console (which drops the row):
// the files of a held set do not turn into deletions one by one while the
// customer repairs it, nor after a restart.
//
// Files missing for the first time (gone, not already held; a moved file's
// old path is gone like any other) are
// held when, counted with the files still held and with the transformation
// files missing from the same repo, massDeletionFiles or more are missing
// (filesToHold). One notification per distinct set of held files.
func (m *WorkflowMirror) guardMassDeletion(ctx context.Context, customerSlug string, st *workflowAdoptState) error {
	st.held = map[WorkflowID]bool{}
	if m.Importer == nil || st.repoEmpty {
		return nil // nothing would be deleted anyway
	}
	missing := m.sortMissing(ctx, st)
	others := 0
	if len(missing) > 0 {
		var err error
		if others, err = m.missingTransformationFiles(ctx, customerSlug, st); err != nil {
			return err
		}
	}
	hold := filesToHold(missing, others+st.savedMissing)
	for _, f := range hold {
		id := WorkflowID(f.id)
		if err := m.DefinitionRenders.MarkWorkflowDefinitionDeletionHeld(ctx, id, true); err != nil {
			// Not persisted, not deleted: the pass stops here and the next
			// sweep tries again.
			return fmt.Errorf("hold deletion of %s: %w", f.path, err)
		}
		st.held[id] = true
	}
	if len(st.held) == 0 {
		// Nothing held any more: the same files going missing again later is
		// a new event and is reported again.
		m.skips.forget(workflowsDir)
		return nil
	}
	if len(hold) > 0 {
		m.reportHeld(ctx, customerSlug, st)
	}
	return nil
}

// missingTransformationFiles counts the rendered transformation files gone
// from the same repo: the guard counts per repository.
func (m *WorkflowMirror) missingTransformationFiles(ctx context.Context, customerSlug string, st *workflowAdoptState) (int, error) {
	if m.TransformationRenders == nil {
		return 0, nil
	}
	rows, err := m.TransformationRenders.GetTransformationDefinitionRenders(ctx, customerSlug)
	if err != nil {
		return 0, fmt.Errorf("get transformation definition renders: %w", err)
	}
	paths := make([]string, 0, len(rows))
	for _, r := range rows {
		paths = append(paths, r.Path)
	}
	return otherMissing(paths, st.transformationTree), nil
}

// sortMissing walks the rendered files: it puts those an earlier pass held
// and that are still gone into st.held, releases the holds of files that are
// back, and returns every missing file, held or not. The saved workflow is
// left out: its converge writes the file.
func (m *WorkflowMirror) sortMissing(ctx context.Context, st *workflowAdoptState) []missingFile {
	var missing []missingFile
	for _, w := range st.workflows {
		row, tracked := st.renders[w.ID]
		if !tracked {
			continue
		}
		_, inTree := st.yamlTree[row.Path]
		if st.isSaved(w.ID) {
			if !inTree {
				st.savedMissing++ // not deleted, but it counts toward the guard
			}
			continue
		}
		switch {
		case inTree && row.DeletionHeld:
			m.releaseDeletionHold(ctx, w.ID)
		case !inTree:
			if row.DeletionHeld {
				st.held[w.ID] = true
			}
			missing = append(missing, missingFile{id: string(w.ID), path: row.Path, held: row.DeletionHeld})
		}
	}
	return missing
}

// reportHeld raises one notification per distinct set of held files.
func (m *WorkflowMirror) reportHeld(ctx context.Context, customerSlug string, st *workflowAdoptState) {
	held := make([]string, 0, len(st.held))
	for id := range st.held {
		held = append(held, st.renders[id].Path)
	}
	slices.Sort(held)
	trace.SpanFromContext(ctx).AddEvent("workspace.repo.mass_deletion_held",
		trace.WithAttributes(attribute.Int("workspace.repo.missing_files", len(held))))
	// workflowsDir is never a file path, so this key cannot collide with a
	// refused file's.
	if !m.skips.firstReport(workflowsDir, strings.Join(held, "\n")) {
		return
	}
	for _, f := range held {
		recordGitRefusal(ctx, nil, customerSlug, gitDeleteHeld, transformationsRepo, f, "", "", "failed_precondition")
	}
	recordAdoption(ctx, planeWorkflows, outcomeSkipped, attrReason.String("mass deletion"))
	if m.Logger != nil {
		m.Logger.WarnContext(ctx, "workflow files removed in bulk; deleting nothing", "slug", customerSlug, "files", held)
	}
	m.notify(ctx, customerSlug, "Workflow files removed: nothing deleted",
		fmt.Sprintf("%s missing from your workspace repo (%s). Removing several definition files at once (workflows and transformations count together) looks more like a reset or a bad merge than a decision, so no workflow has been deleted and their run history is kept. Restore the files from git history, or delete the workflows in the Console. Once no other definition file is missing, removing a single file deletes its workflow again.", filesMissing(len(held), "workflow"), strings.Join(held, ", ")),
		"/workflows")
}

// releaseDeletionHold clears the hold of a file that is back at its path.
// Best-effort: a hold left set only keeps a workflow that a later removal of
// its file would otherwise delete, and the next pass tries again.
func (m *WorkflowMirror) releaseDeletionHold(ctx context.Context, id WorkflowID) {
	if err := m.DefinitionRenders.MarkWorkflowDefinitionDeletionHeld(ctx, id, false); err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "release workflow deletion hold", "workflow", id, "err", err)
	}
}

// adoptDeletion deletes a workflow whose rendered file was removed from the
// repo (box only, never on an empty listing or a held mass deletion).
func (m *WorkflowMirror) adoptDeletion(ctx context.Context, w *Workflow, filePath string, st *workflowAdoptState) error {
	if m.Importer == nil || st.repoEmpty || st.held[w.ID] {
		return nil
	}
	ev, err := beginGitChange(ctx, st.client, w.CustomerSlug, gitDelete, transformationsRepo, filePath, string(w.ID), "")
	if err != nil {
		return fmt.Errorf("adopt deletion of %s: %w", filePath, err)
	}
	if err := m.Workflows.DeleteWorkflow(ctx, w.ID, Precondition{}); err != nil {
		if errors.Is(err, ErrWorkflowNotFound) {
			ev.Finish(ctx, AuditInvalid, "not_found", nil)
			return nil
		}
		finishGitChange(ctx, ev, "", err)
		return fmt.Errorf("adopt deletion of %s: %w", filePath, err)
	}
	finishGitChange(ctx, ev, "", nil)
	recordAdoption(ctx, planeWorkflows, outcomeDeleted, attrRepoPath.String(filePath), attrWorkflowID.String(string(w.ID)))
	m.notify(ctx, w.CustomerSlug, "Workflow deleted from your repo",
		fmt.Sprintf("%s was removed outside the Console, so the workflow %q and its run history have been deleted. Restore the file from git history to bring the definition back.", filePath, w.DisplayName),
		"/workflows")
	return nil
}

// refuseTracked records the refused sha on the render row (once-per-commit
// guard) and tells the user.
func (m *WorkflowMirror) refuseTracked(ctx context.Context, w *Workflow, filePath, treeSHA, reason string) {
	if err := m.DefinitionRenders.MarkWorkflowDefinitionRefused(ctx, w.ID, treeSHA); err != nil {
		if m.Logger != nil {
			m.Logger.WarnContext(ctx, "mark workflow refused", "workflow", w.ID, "err", err)
		}
		return
	}
	recordGitRefusal(ctx, nil, w.CustomerSlug, gitRefused, transformationsRepo, filePath, string(w.ID), treeSHA, "invalid_argument")
	recordAdoption(ctx, planeWorkflows, outcomeRefused,
		attrRepoPath.String(filePath), attrWorkflowID.String(string(w.ID)), attrReason.String(reason))
	m.notify(ctx, w.CustomerSlug, "Workflow file edit could not be applied",
		fmt.Sprintf("%s was edited outside the Console, but %s. The Console keeps its current configuration; fix the file or save the workflow in the Console to overwrite it.", filePath, reason),
		workflowLink(w.ID))
}

// refuseFile reports a file that has no render row to carry a refused sha:
// once per (path, blob sha) for the life of the process.
func (m *WorkflowMirror) refuseFile(ctx context.Context, customerSlug, filePath, blobSHA, reason string) {
	if !m.skips.firstReport(filePath, blobSHA) {
		return
	}
	recordGitRefusal(ctx, nil, customerSlug, gitImportRefused, transformationsRepo, filePath, "", blobSHA, "invalid_argument")
	recordAdoption(ctx, planeWorkflows, outcomeRefused, attrRepoPath.String(filePath), attrReason.String(reason))
	if m.Logger != nil {
		m.Logger.WarnContext(ctx, "workflow file not applied", "path", filePath, "reason", reason)
	}
	m.notify(ctx, customerSlug, "Workflow file could not be applied",
		fmt.Sprintf("%s in your workspace repo could not be applied: %s. Nothing was changed; fix the file and commit again.", filePath, reason),
		"/workflows")
}

func workflowLink(id WorkflowID) string { return "/workflows?workflow=" + string(id) }
