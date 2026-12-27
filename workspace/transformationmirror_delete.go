package workspace

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// WorkflowDefinitionRenderReader reads the workflow render bookkeeping: the
// transformation pass counts the workflow files of its repo that are missing.
type WorkflowDefinitionRenderReader interface {
	GetWorkflowDefinitionRenders(ctx context.Context, customerSlug string) (map[WorkflowID]WorkflowDefinitionRender, error)
}

// TransformationDefinitionRenderReader is the workflow pass's counterpart.
type TransformationDefinitionRenderReader interface {
	GetTransformationDefinitionRenders(ctx context.Context, customerSlug string) (map[TransformationID]TransformationDefinitionRender, error)
}

// adoptDeletions deletes the transformations whose rendered file is gone
// from the repo (box only; see mirror_deletions.go for what stops one),
// reporting whether it deleted any, then gives out the display names that
// freed. The caller holds HoldSaves.
func (m *TransformationMirror) adoptDeletions(ctx context.Context, customerSlug string) (bool, error) {
	deleted, err := m.deleteGone(ctx, customerSlug)
	if err != nil {
		return deleted, err
	}
	return deleted, m.applyPendingDisplayNames(ctx, customerSlug)
}

// applyPendingDisplayNames gives each imported transformation waiting for
// its file's display name that name, once no other transformation holds it.
// One whose holder is not on its way out (its file is in the repo, or the
// deletions just kept it) is reported once and stops waiting.
func (m *TransformationMirror) applyPendingDisplayNames(ctx context.Context, customerSlug string) error {
	if m.DefinitionRenders == nil {
		return nil
	}
	rows, err := m.DefinitionRenders.GetTransformationDefinitionRenders(ctx, customerSlug)
	if err != nil {
		return fmt.Errorf("get transformation definition renders: %w", err)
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

func (m *TransformationMirror) applyPendingDisplayName(ctx context.Context, customerSlug string, id TransformationID, display string, rows map[TransformationID]TransformationDefinitionRender) error {
	t, err := m.Transformations.GetTransformation(ctx, id)
	if errors.Is(err, ErrTransformationNotFound) {
		return nil // the row goes with it
	}
	if err != nil {
		return fmt.Errorf("get transformation %s: %w", id, err)
	}
	if t.DisplayName != t.Name {
		m.setPendingDisplayName(ctx, id, "") // renamed since, in the Console or the file
		return nil
	}
	if displayNameProblem(display) != "" {
		// Recorded before 0.86.0 from a file's padded display_name, which
		// the schema now refuses: the row keeps its name, and the next
		// render writes that into the file.
		m.setPendingDisplayName(ctx, id, "")
		return nil
	}
	t.DisplayName, t.UpdatedAt = display, time.Now()
	err = m.Transformations.UpdateTransformation(ctx, t)
	if errors.Is(err, ErrTransformationAlreadyExists) {
		return m.displayNameStillHeld(ctx, customerSlug, t, display, rows)
	}
	if err != nil {
		return fmt.Errorf("give %s its display name: %w", id, err)
	}
	m.setPendingDisplayName(ctx, id, "")
	return nil
}

// displayNameStillHeld waits for a holder whose deletion is pending, and
// otherwise tells the user the display name is taken and stops waiting: the
// next render writes the transformation's name into its file.
func (m *TransformationMirror) displayNameStillHeld(ctx context.Context, customerSlug string, t *Transformation, display string, rows map[TransformationID]TransformationDefinitionRender) error {
	all, err := m.Transformations.ListTransformationsByCustomer(ctx, customerSlug)
	if err != nil {
		return fmt.Errorf("list transformations: %w", err)
	}
	holder := ""
	for _, o := range all {
		if o.ID != t.ID && o.DisplayName == display {
			if rows[o.ID].DeletionPending() {
				return nil // on its way out: the next pass tries again
			}
			holder = o.Name
		}
	}
	if holder == "" {
		return nil // freed since the update: the next pass takes it
	}
	m.setPendingDisplayName(ctx, t.ID, "")
	filePath := transformationsDir + t.Name + ".yaml"
	m.notify(ctx, Notification{
		CustomerSlug: customerSlug,
		Type:         "info",
		Title:        "Transformation display name already taken",
		Body: fmt.Sprintf("%s asks for the display name %q, which the transformation %s already has, so it shows its name %s instead. Give one of them another display name, in the Console or in its file.",
			filePath, display, holder, t.Name),
		Link: transformationLink(t.ID),
	})
	return nil
}

// setPendingDisplayName records the display name t waits for, or clears it
// with "". Best-effort: a lost record leaves the transformation its name as
// its display name, which the next render writes into its file.
func (m *TransformationMirror) setPendingDisplayName(ctx context.Context, id TransformationID, display string) {
	if m.DefinitionRenders == nil {
		return
	}
	if err := m.DefinitionRenders.SetTransformationPendingDisplayName(ctx, id, display); err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "record pending transformation display name", "transformation", id, "err", err)
	}
}

// deleteGone is adoptDeletions' deletions.
func (m *TransformationMirror) deleteGone(ctx context.Context, customerSlug string) (bool, error) {
	st, err := m.deletionState(ctx, customerSlug)
	if err != nil || st == nil {
		return false, err
	}
	missing := m.sortMissing(ctx, st)
	if len(missing) == 0 {
		m.deletionSkips.forget(transformationsDir)
		return false, nil
	}
	others, err := m.missingWorkflowFiles(ctx, customerSlug, st)
	if err != nil {
		return false, err
	}
	others += st.savedMissing
	held, err := m.guardMassDeletion(ctx, customerSlug, missing, others)
	if err != nil {
		return false, err
	}
	return m.deleteMissing(ctx, st, missing, held)
}

// deletionState is the snapshot a deletion pass works from, or nil when it
// has nothing to do (PipelineMirror.deletionState).
func (m *TransformationMirror) deletionState(ctx context.Context, customerSlug string) (*transformationAdoptState, error) {
	if m.Importer == nil || m.DefinitionRenders == nil {
		return nil, nil
	}
	client, _, ok, err := boxMirrorClientFor(ctx, m.Workspaces, m.Credentials, m.NewClient, customerSlug, m.Logger)
	if err != nil || !ok {
		return nil, err
	}
	st, err := m.loadAdoptState(ctx, client, customerSlug)
	if err != nil || st.repoEmpty {
		return nil, err
	}
	return st, nil
}

// deleteMissing deletes the missing files' transformations that are not
// held, reporting whether it deleted any.
func (m *TransformationMirror) deleteMissing(ctx context.Context, st *transformationAdoptState, missing []missingFile, held map[string]bool) (bool, error) {
	deleted := false
	for _, f := range missing {
		if held[f.id] {
			continue
		}
		ok, err := m.adoptDeletion(ctx, st.client, TransformationID(f.id), f.path, st.renders[TransformationID(f.id)])
		if err != nil {
			return deleted, err
		}
		deleted = deleted || ok
	}
	return deleted, nil
}

// sortMissing returns the rendered files the tree no longer has, and clears
// the hold or refusal of a file that is back. The saved transformation is
// left out: its converge writes the file.
func (m *TransformationMirror) sortMissing(ctx context.Context, st *transformationAdoptState) []missingFile {
	var missing []missingFile
	for _, t := range st.transformations {
		row, tracked := st.renders[t.ID]
		if !tracked {
			continue
		}
		_, inTree := st.yamlTree[row.Path]
		if st.isSaved(t.ID) {
			if !inTree {
				st.savedMissing++ // not deleted, but it counts toward the guard
			}
			continue
		}
		if inTree {
			m.fileBack(ctx, t.ID, row)
			continue
		}
		missing = append(missing, missingFile{id: string(t.ID), path: row.Path, held: row.DeletionHeld})
	}
	return missing
}

// fileBack clears the hold or refusal of a transformation whose file is in
// the tree again, and forgets its refusal notification.
func (m *TransformationMirror) fileBack(ctx context.Context, id TransformationID, row TransformationDefinitionRender) {
	m.deletionSkips.forget(row.Path)
	if !row.DeletionPending() {
		return
	}
	if err := m.DefinitionRenders.MarkTransformationDefinitionDeletion(ctx, id, false, false); err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "clear transformation deletion flags", "transformation", id, "err", err)
	}
}

// missingWorkflowFiles counts the rendered workflow files gone from the same
// repo: the guard counts per repository.
func (m *TransformationMirror) missingWorkflowFiles(ctx context.Context, customerSlug string, st *transformationAdoptState) (int, error) {
	if m.WorkflowRenders == nil {
		return 0, nil
	}
	rows, err := m.WorkflowRenders.GetWorkflowDefinitionRenders(ctx, customerSlug)
	if err != nil {
		return 0, fmt.Errorf("get workflow definition renders: %w", err)
	}
	paths := make([]string, 0, len(rows))
	for _, r := range rows {
		paths = append(paths, r.Path)
	}
	return otherMissing(paths, st.workflowTree), nil
}

// guardMassDeletion holds the missing files when massDeletionFiles or more
// definition files of the repo are missing at once, and returns every held
// one.
func (m *TransformationMirror) guardMassDeletion(ctx context.Context, customerSlug string, missing []missingFile, others int) (map[string]bool, error) {
	held := map[string]bool{}
	for _, f := range missing {
		if f.held {
			held[f.id] = true
		}
	}
	hold := filesToHold(missing, others)
	for _, f := range hold {
		if err := m.DefinitionRenders.MarkTransformationDefinitionDeletion(ctx, TransformationID(f.id), true, false); err != nil {
			return nil, fmt.Errorf("hold deletion of %s: %w", f.path, err)
		}
		held[f.id] = true
	}
	if len(held) == 0 {
		m.deletionSkips.forget(transformationsDir)
		return held, nil
	}
	if len(hold) > 0 {
		m.reportHeld(ctx, customerSlug, heldPaths(missing, held))
	}
	return held, nil
}

// reportHeld raises one notification per distinct set of held files.
func (m *TransformationMirror) reportHeld(ctx context.Context, customerSlug string, held []string) {
	trace.SpanFromContext(ctx).AddEvent("workspace.repo.mass_deletion_held",
		trace.WithAttributes(attribute.Int("workspace.repo.missing_files", len(held))))
	if !m.deletionSkips.firstReport(transformationsDir, strings.Join(held, "\n")) {
		return
	}
	for _, f := range held {
		recordGitRefusal(ctx, nil, customerSlug, gitDeleteHeld, transformationsRepo, f, "", "", "failed_precondition")
	}
	recordAdoption(ctx, planeTransformations, outcomeSkipped, attrReason.String("mass deletion"))
	if m.Logger != nil {
		m.Logger.WarnContext(ctx, "transformation files removed in bulk; deleting nothing", "slug", customerSlug, "files", held)
	}
	m.notify(ctx, Notification{
		CustomerSlug: customerSlug,
		Type:         "info",
		Title:        "Transformation files removed: nothing deleted",
		Body:         fmt.Sprintf("%s missing from your workspace repo (%s). Removing several definition files at once (transformations and workflows count together) looks more like a reset or a bad merge than a decision, so no transformation has been deleted and their run history is kept. Restore the files from git history, or delete the transformations in the Console. Once no other definition file is missing, removing a single file deletes its transformation again.", filesMissing(len(held), "transformation"), strings.Join(held, ", ")),
		Link:         "/transformations",
	})
}

// adoptDeletion deletes one transformation whose file was removed, or
// records why it can't be: a workflow step runs it. It reports whether it
// deleted.
func (m *TransformationMirror) adoptDeletion(ctx context.Context, client RepoFileClient, id TransformationID, filePath string, row TransformationDefinitionRender) (bool, error) {
	t, err := m.Transformations.GetTransformation(ctx, id)
	if errors.Is(err, ErrTransformationNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("get transformation %s: %w", id, err)
	}
	// Asked first, so a deletion held for its dependants is not an event
	// on every pass: refuseDeletion records it once.
	if deps, derr := m.Transformations.TransformationDependants(ctx, id); derr == nil && len(deps) > 0 {
		m.refuseDeletion(ctx, t, filePath, row, &ErrInUse{Dependants: deps})
		return false, nil
	}
	ev, err := beginGitChange(ctx, client, t.CustomerSlug, gitDelete, transformationsRepo, filePath, string(id), "")
	if err != nil {
		return false, fmt.Errorf("adopt deletion of %s: %w", filePath, err)
	}
	err = m.Transformations.DeleteTransformation(ctx, id, Precondition{})
	var inUse *ErrInUse
	switch {
	case errors.As(err, &inUse):
		ev.Finish(ctx, AuditInvalid, "failed_precondition", nil)
		m.refuseDeletion(ctx, t, filePath, row, inUse)
		return false, nil
	case errors.Is(err, ErrTransformationNotFound):
		ev.Finish(ctx, AuditInvalid, "not_found", nil)
		return false, nil
	case err != nil:
		finishGitChange(ctx, ev, "", err)
		return false, fmt.Errorf("adopt deletion of %s: %w", filePath, err)
	}
	finishGitChange(ctx, ev, "", nil)
	m.deletionSkips.forget(filePath)
	recordAdoption(ctx, planeTransformations, outcomeDeleted, attrRepoPath.String(filePath), attrTransformID.String(string(id)))
	m.notify(ctx, Notification{
		CustomerSlug: t.CustomerSlug,
		Type:         "info",
		Title:        "Transformation deleted from your repo",
		Body:         fmt.Sprintf("%s was removed outside the Console, so the transformation %s and its run history have been deleted. Restore the file from git history to bring the definition back.", filePath, t.DisplayName),
		Link:         "/transformations",
	})
	return true, nil
}

// refuseDeletion keeps a transformation a workflow still runs, and says so
// once per set of dependants. The deletion is tried again on every pass.
func (m *TransformationMirror) refuseDeletion(ctx context.Context, t *Transformation, filePath string, row TransformationDefinitionRender, inUse *ErrInUse) {
	if !row.DeletionRefused {
		if err := m.DefinitionRenders.MarkTransformationDefinitionDeletion(ctx, t.ID, false, true); err != nil && m.Logger != nil {
			m.Logger.WarnContext(ctx, "mark transformation deletion refused", "transformation", t.ID, "err", err)
		}
	}
	if !m.deletionSkips.firstReport(filePath, refusedDeletionKey(inUse)) {
		return
	}
	recordGitRefusal(ctx, nil, t.CustomerSlug, gitDeleteHeld, transformationsRepo, filePath, string(t.ID), "", "failed_precondition")
	recordAdoption(ctx, planeTransformations, outcomeRefused, attrRepoPath.String(filePath),
		attrTransformID.String(string(t.ID)), attrReason.String("in use"))
	m.notify(ctx, Notification{
		CustomerSlug: t.CustomerSlug,
		Type:         "info",
		Title:        "Transformation file removed, but the transformation is still in use",
		Body:         fmt.Sprintf("%s was removed outside the Console, but the transformation %s is %s. It has not been deleted; once nothing uses it any more, it is deleted on the next check of the repo.", filePath, t.DisplayName, inUse.Error()),
		Link:         transformationLink(t.ID),
	})
}

// notify sends n, best-effort.
func (m *TransformationMirror) notify(ctx context.Context, n Notification) {
	if m.Notifications == nil {
		return
	}
	if err := m.Notifications.Notify(ctx, n); err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "notify", "title", n.Title, "err", err)
	}
}
