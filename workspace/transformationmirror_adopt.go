package workspace

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Adopt-on-drift for transformations (control-plane/workspace-split Phase
// 2F, the twin of the pipeline adopt pass): the box's transformations repo
// is the source of truth for execution configs, so out-of-band commits to
// transformations/<name>.yaml are pulled INTO the database instead of being
// overwritten. Strictly read-only toward the repo.
//
// Semantics per foreign commit (blob sha differs from the last recorded
// render):
//   - parses cleanly, trigger pipeline (if any) belongs to the same
//     customer → the row adopts the repo state; the user is notified
//     "updated from your repo".
//   - anything else → the file is left alone, the user is notified once
//     (the refused sha is recorded), and the row keeps its state. The next
//     Console save still overwrites — an explicit save is newer intent.
//
// On the box (Importer wired) a new file is imported (importUnrendered) and
// a rendered file that is gone deletes its transformation (adoptDeletions,
// after the mass-deletion guard, counted with the workflow files of the same
// repo, and the reference check, mirror_deletions.go). Git credentials are
// never part of the file, so they are never touched.

// AdoptCustomer runs one adopt pass for a customer, deletions included.
// Out-of-scope customers (shared substrate, no deposited credential) are
// skipped silently.
func (m *TransformationMirror) AdoptCustomer(ctx context.Context, customerSlug string) (err error) {
	ctx, span := tracer.Start(ctx, "TransformationMirror.AdoptCustomer", trace.WithAttributes(
		attrSlug.String(customerSlug),
		attrRepoPlane.String(planeTransformations),
	))
	defer func() { endSpan(span, err) }()

	// Under the lock of the API's saves, from reading the rows on: a dataset
	// and a schema of the same name can't both pass their checks.
	lctx, unlock := m.Schemas.HoldSaves(ctx)
	changed, err := m.adoptChanges(lctx, customerSlug)
	if err == nil {
		var deleted bool
		deleted, err = m.adoptDeletions(lctx, customerSlug)
		changed = changed || deleted
	}
	unlock()
	if changed {
		m.schemasChanged(ctx, customerSlug)
	}
	return err
}

// schemasChanged runs OnSchemasChanged, outside the saves lock (the
// reconcile it starts takes the lock itself).
func (m *TransformationMirror) schemasChanged(ctx context.Context, customerSlug string) {
	if m.OnSchemasChanged != nil {
		m.OnSchemasChanged(WithoutSavesHold(ctx), customerSlug)
	}
}

// adoptChanges is the import and adopt pass without deletions, reporting
// whether it took any transformation from the repo. The caller holds
// HoldSaves.
func (m *TransformationMirror) adoptChanges(ctx context.Context, customerSlug string) (bool, error) {
	client, _, ok, err := boxMirrorClientFor(ctx, m.Workspaces, m.Credentials, m.NewClient, customerSlug, m.Logger)
	if err != nil || !ok || m.DefinitionRenders == nil {
		return false, err // no bookkeeping — cannot tell foreign commits apart
	}
	st, err := m.loadAdoptState(ctx, client, customerSlug)
	if err != nil {
		return false, err
	}
	trace.SpanFromContext(ctx).SetAttributes(
		attribute.Int("workspace.repo.definition_files", len(st.yamlTree)),
		attribute.Int("workspace.transformations", len(st.transformations)),
	)
	// Hydration first (Phase 3B): rows created here match the tree exactly,
	// so the adopt loop below has nothing left to do for them.
	imported, err := m.importUnrendered(ctx, client, customerSlug, st)
	if err != nil {
		return imported > 0, err
	}
	adopted, err := m.adoptAll(ctx, client, st)
	return imported > 0 || adopted, err
}

// adoptAll runs adoptDefinition for every row but the one being saved,
// reporting whether any was adopted.
func (m *TransformationMirror) adoptAll(ctx context.Context, client RepoFileClient, st *transformationAdoptState) (bool, error) {
	changed := false
	for i := range st.transformations {
		if st.isSaved(st.transformations[i].ID) {
			continue // the save's converge writes it
		}
		adopted, err := m.adoptDefinition(ctx, client, &st.transformations[i], st.renders, st.yamlTree)
		if err != nil {
			return changed, err
		}
		changed = changed || adopted
	}
	return changed, nil
}

// transformationAdoptState is the snapshot one adopt pass works from: the
// managed transformations/*.yaml files, and the rows they map onto.
type transformationAdoptState struct {
	// client is the repo the pass reads, for the audit trail's commit list.
	client          RepoFileClient
	transformations []Transformation
	renders         map[TransformationID]TransformationDefinitionRender
	yamlTree        map[string]string
	// workflowTree is the repo's workflows/*.yaml, for the mass-deletion
	// guard, which counts both kinds of the one repo.
	workflowTree map[string]string
	// repoEmpty is a listing with no files at all: a reset or unreadable
	// repo, never a reason to delete anything.
	repoEmpty bool
	// saved is the transformation whose save runs this pass, if any.
	saved savedResource
	// savedMissing is 1 when the saved transformation's own file is gone: it
	// is not deleted, but it still counts toward the mass-deletion guard.
	savedMissing int
}

func (st *transformationAdoptState) isSaved(id TransformationID) bool {
	return st.saved.id != "" && st.saved.id == string(id)
}

func (m *TransformationMirror) loadAdoptState(ctx context.Context, client RepoFileClient, customerSlug string) (*transformationAdoptState, error) {
	tree, err := client.ListTree(ctx, transformationsRepo)
	if err != nil {
		return nil, fmt.Errorf("list %s tree: %w", transformationsRepo, err)
	}
	st := &transformationAdoptState{
		client:       client,
		yamlTree:     transformationTreeYAML(tree),
		workflowTree: workflowTreeYAML(tree),
		repoEmpty:    len(tree) == 0,
	}
	st.saved, _ = savedOf(ctx, planeTransformations)

	if st.transformations, err = m.Transformations.ListTransformationsByCustomer(ctx, customerSlug); err != nil {
		return nil, fmt.Errorf("list transformations: %w", err)
	}
	if st.renders, err = m.DefinitionRenders.GetTransformationDefinitionRenders(ctx, customerSlug); err != nil {
		return nil, fmt.Errorf("get definition renders: %w", err)
	}
	return st, nil
}

// adoptDefinition inspects one transformation's rendered file for a foreign
// commit and adopts or refuses it, reporting whether it adopted. A file that
// is gone is adoptDeletions'.
func (m *TransformationMirror) adoptDefinition(ctx context.Context, client RepoFileClient, t *Transformation, defRenders map[TransformationID]TransformationDefinitionRender, yamlTree map[string]string) (bool, error) {
	row, tracked := defRenders[t.ID]
	if !tracked {
		return false, nil // never rendered — the next save-converge bootstraps it
	}
	treeSHA, inTree := yamlTree[row.Path]
	if !inTree || treeSHA == row.BlobSHA {
		return false, nil
	}
	if treeSHA == row.RefusedBlobSHA {
		return false, nil // already refused and reported this exact commit
	}

	content, current, err := m.readForeignEdit(ctx, client, row.Path, t.ID)
	if err != nil || current == nil {
		return false, err
	}
	if reason, err := m.takeEdit(ctx, client, content, current, row.Path, treeSHA); err != nil || reason != "" {
		if reason != "" {
			m.refuseAdoption(ctx, client, t, row.Path, treeSHA, reason)
		}
		return false, err
	}
	recordAdoption(ctx, planeTransformations, outcomeAdopted,
		attrRepoPath.String(row.Path), attrTransformID.String(string(t.ID)))
	m.recordDefinitionRender(ctx, t.ID, row.Path, treeSHA)
	m.notifyAdopted(ctx, t.CustomerSlug, row.Path)
	return true, nil
}

// takeEdit parses a foreign edit and writes it over its row, or returns the
// user-facing reason it can't: a display name another transformation holds
// is a refusal, not an error.
func (m *TransformationMirror) takeEdit(ctx context.Context, client RepoFileClient, content string, current *Transformation, filePath, treeSHA string) (string, error) {
	adopted, reason, err := m.parseAdoptableTransformation(ctx, content, current)
	if err != nil || adopted == nil {
		return reason, err
	}
	ev, err := beginGitChange(ctx, client, current.CustomerSlug, gitAdopt, transformationsRepo, filePath, string(current.ID), treeSHA)
	if err != nil {
		return "", fmt.Errorf("adopt %s: %w", filePath, err)
	}
	adopted.UpdatedAt = time.Now()
	err = m.Transformations.UpdateTransformation(ctx, adopted)
	if errors.Is(err, ErrTransformationAlreadyExists) {
		// Refused: the refusal's own event follows.
		ev.Finish(ctx, AuditInvalid, "already_exists", nil)
		return fmt.Sprintf("another transformation already uses the display name %q", adopted.DisplayName), nil
	}
	finishGitChange(ctx, ev, "", err)
	if err != nil {
		return "", fmt.Errorf("adopt %s: %w", filePath, err)
	}
	return "", nil
}

// readForeignEdit reads the edited file and the whole row it edits: the
// listed row carries no git credentials (the list never selects them), and
// the adopted row keeps the stored ones. A nil row means it was deleted since
// the list, and there is nothing to adopt into.
func (m *TransformationMirror) readForeignEdit(ctx context.Context, client RepoFileClient, filePath string, id TransformationID) (string, *Transformation, error) {
	content, _, err := client.GetContents(ctx, transformationsRepo, filePath)
	if err != nil {
		return "", nil, fmt.Errorf("get %s: %w", filePath, err)
	}
	current, err := m.Transformations.GetTransformation(ctx, id)
	if errors.Is(err, ErrTransformationNotFound) {
		return "", nil, nil
	}
	if err != nil {
		return "", nil, fmt.Errorf("get transformation %s: %w", id, err)
	}
	return content, current, nil
}

// fileSchemas normalizes a file's schemas and refuses names a pipeline loads
// into, among those the transformation doesn't list already. A namespace that
// exists without being made for transformations is refused later, by the
// reconcile pass, which grants nothing on it.
func (m *TransformationMirror) fileSchemas(ctx context.Context, raw, current []string, customerSlug string) ([]string, string, error) {
	schemas, err := NormalizeSchemas(raw)
	if err != nil {
		return nil, "the file's schemas are not valid: " + err.Error(), nil
	}
	added := addedSchemas(schemas, current)
	if len(added) == 0 {
		return schemas, "", nil
	}
	pipelines, err := m.Pipelines.ListPipelinesByCustomer(ctx, customerSlug)
	if err != nil {
		return nil, "", fmt.Errorf("list pipelines: %w", err)
	}
	if msg := schemaPipelineConflict(added, pipelines); msg != "" {
		return nil, msg, nil
	}
	return schemas, "", nil
}

// adoptableRepoAndTrigger is fileRepoAndTrigger for an edit of an existing
// transformation, which also keeps its stored git credentials: a file that
// moves repo_url to another host is refused rather than handed them.
func (m *TransformationMirror) adoptableRepoAndTrigger(ctx context.Context, f transformationFile, current *Transformation) (triggerPipeline, string, error) {
	if checkKeptGitCredentials(current, f.RepoURL) != nil {
		return triggerPipeline{}, "the file moves repo_url to another host, and the stored git credentials stay with the old one; change it in the Console and enter them again", nil
	}
	return m.fileRepoAndTrigger(ctx, f, current.CustomerSlug)
}

// parseAdoptableTransformation strictly parses a foreign edit against the
// current row. It returns the transformation to store, or nil with a
// user-facing reason the edit cannot be adopted. A trigger pipeline lookup
// failure other than not-found is a real error and aborts the pass.
func (m *TransformationMirror) parseAdoptableTransformation(ctx context.Context, content string, current *Transformation) (*Transformation, string, error) {
	// The path names the transformation: a file copied over another one is
	// an edit of the transformation its path names.
	f, reason, err := parseTransformationFile(content)
	if err != nil || reason != "" {
		return nil, reason, err
	}
	trigger, reason, err := m.adoptableRepoAndTrigger(ctx, f, current)
	if err != nil || reason != "" {
		return nil, reason, err
	}
	schemas, reason, err := m.fileSchemas(ctx, f.Schemas, current.Schemas, current.CustomerSlug)
	if err != nil || reason != "" {
		return nil, reason, err
	}
	// The name is the path, which this edit did not move; a file with no
	// display name keeps the current one.
	adopted := &Transformation{
		ID:                       current.ID,
		CustomerSlug:             current.CustomerSlug,
		Name:                     current.Name,
		DisplayName:              cmp.Or(f.displayName(), current.DisplayName),
		RepoURL:                  f.RepoURL,
		RepoRef:                  f.RepoRef,
		GitCredentials:           current.GitCredentials,
		Schedule:                 trimSchedule(f.Schedule),
		TriggerAfterPipelineID:   trigger.id,
		TriggerAfterPipelineName: trigger.name,
		DBTSelector:              f.DBTSelector,
		Enabled:                  f.Enabled,
		Schemas:                  schemas,
		CreatedAt:                current.CreatedAt,
	}
	if adopted.RepoRef == "" {
		adopted.RepoRef = "main"
	}
	// The file's own display_name the schema checked; one kept from the row
	// may predate the rule, and this edit is the save that must fix it.
	if msg := displayNameProblem(adopted.DisplayName); msg != "" {
		return nil, "its display name is not valid: " + msg + " (write it in a display_name: line)", nil
	}
	return adopted, "", nil
}

// refuseAdoption records the refused sha (once-per-commit notification
// guard) and tells the user their edit could not be taken over.
func (m *TransformationMirror) refuseAdoption(ctx context.Context, client RepoFileClient, t *Transformation, filePath, treeSHA, reason string) {
	if err := m.DefinitionRenders.MarkTransformationDefinitionRefused(ctx, t.ID, treeSHA); err != nil {
		if m.Logger != nil {
			m.Logger.WarnContext(ctx, "mark transformation refused", "transformation", t.ID, "err", err)
		}
		return
	}
	recordGitRefusal(ctx, client, t.CustomerSlug, gitRefused, transformationsRepo, filePath, string(t.ID), treeSHA, "invalid_argument")
	recordAdoption(ctx, planeTransformations, outcomeRefused,
		attrRepoPath.String(filePath), attrTransformID.String(string(t.ID)), attrReason.String(reason))
	if m.Notifications == nil {
		return
	}
	n := Notification{
		CustomerSlug: t.CustomerSlug,
		Type:         "info",
		Title:        "Transformation file edit could not be applied",
		Body:         fmt.Sprintf("%s was edited outside the Console, but %s. The Console keeps its current configuration; fix the file or save the transformation in the Console to overwrite it.", filePath, reason),
		Link:         transformationLink(t.ID),
	}
	if err := m.Notifications.Notify(ctx, n); err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "notify refused transformation adoption", "transformation", t.ID, "err", err)
	}
}

// notifyAdopted raises the "updated from git" notification. Best-effort.
func (m *TransformationMirror) notifyAdopted(ctx context.Context, customerSlug, filePath string) {
	if m.Notifications == nil {
		return
	}
	n := Notification{
		CustomerSlug: customerSlug,
		Type:         "info",
		Title:        "Transformation updated from your repo",
		Body:         fmt.Sprintf("%s was edited outside the Console; the change has been applied to the transformation.", filePath),
		Link:         "/transformations",
	}
	if err := m.Notifications.Notify(ctx, n); err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "notify adopted transformation", "customer", customerSlug, "err", err)
	}
}
