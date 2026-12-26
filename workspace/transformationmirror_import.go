package workspace

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Hydration for transformations — the twin of the pipeline import pass (see
// pipelinemirror_import.go): every transformations/<name>.yaml this database
// does not track yet becomes a row named by the file's stem, under a minted
// id. Read-only toward
// the repo, never deletes, and enabled only by wiring Importer (the box binary
// does; central does not).
//
// Git credentials for connected external repos are never rendered, so an
// imported transformation starts with none. That is correct for the box's own
// hosted repos, which the dbt runner reaches with box-local credentials; a
// transformation pointing at a customer's external repo needs its credentials
// re-entered once the Console saves through the box (Phase 3C).

// TransformationImporter creates a transformation row with a caller-supplied
// id, preserving the id the repo file carries (CreateTransformation lets
// Postgres mint one).
type TransformationImporter interface {
	ImportTransformation(ctx context.Context, t *Transformation) error
}

// importUnrendered creates a row for every transformation file the database
// does not track. A file it cannot take is left in place and reported once;
// only a repo read or an unexpected write failure aborts the pass.
func (m *TransformationMirror) importUnrendered(ctx context.Context, client RepoFileClient, customerSlug string, st *transformationAdoptState) (int, error) {
	if m.Importer == nil {
		return 0, nil
	}
	tracked := trackedPaths(st.renders, func(r TransformationDefinitionRender) string { return r.Path })
	// The file of the transformation being saved: a deleted one's is still
	// in the tree, and taking it would bring it straight back.
	tracked[transformationsDir+st.saved.name+".yaml"] = true
	taken := newImportedSet[TransformationID]()
	// Names whose transformation has its file: an id-less file under such a
	// name is someone else's, not that transformation's own untracked file.
	trackedNames := make(map[string]bool)
	for _, t := range st.transformations {
		taken.add(t.ID, t.Name)
		taken.displayNames[t.DisplayName] = true
		if _, ok := st.renders[t.ID]; ok {
			trackedNames[t.Name] = true
		}
	}

	imported := 0
	for _, filePath := range sortedPaths(st.yamlTree) {
		if tracked[filePath] {
			continue // this database rendered it; drift is the adopt pass's job
		}
		ok, err := m.importFile(ctx, client, customerSlug, filePath, st.yamlTree[filePath], taken, trackedNames)
		if err != nil {
			return imported, err
		}
		if ok {
			imported++
		}
	}

	if imported > 0 && m.Logger != nil {
		m.Logger.InfoContext(ctx, "transformations imported from repo", "customer", customerSlug, "count", imported)
	}
	return imported, nil
}

// importFile reads one untracked execution config and creates its row,
// reporting whether it did.
func (m *TransformationMirror) importFile(ctx context.Context, client RepoFileClient, customerSlug, filePath, blobSHA string, taken importedSet[TransformationID], trackedNames map[string]bool) (bool, error) {
	content, _, err := client.GetContents(ctx, transformationsRepo, filePath)
	if err != nil {
		return false, fmt.Errorf("get %s: %w", filePath, err)
	}
	t, reason, err := m.parseImportableTransformation(ctx, content, customerSlug, filePath, taken, trackedNames)
	if err != nil {
		return false, err
	}
	if t == nil {
		if schemaRefusal(DefinitionTransformation, content, reason) {
			m.refuseImport(ctx, client, customerSlug, filePath, blobSHA, reason)
		} else {
			m.reportImportSkip(ctx, client, customerSlug, filePath, blobSHA, reason)
		}
		return false, nil
	}
	ev, err := beginGitChange(ctx, client, customerSlug, gitImport, transformationsRepo, filePath, "", blobSHA)
	if err != nil {
		return false, fmt.Errorf("import %s: %w", filePath, err)
	}
	if err := m.Importer.ImportTransformation(ctx, t); err != nil {
		if errors.Is(err, ErrTransformationAlreadyExists) {
			ev.Finish(ctx, AuditInvalid, "already_exists", nil)
			m.reportImportSkip(ctx, nil, customerSlug, filePath, blobSHA, "a transformation with that id, name or display name already exists")
			return false, nil
		}
		finishGitChange(ctx, ev, "", err)
		return false, fmt.Errorf("import %s: %w", filePath, err)
	}
	finishGitChange(ctx, ev, string(t.ID), nil)
	recordAdoption(ctx, planeTransformations, outcomeImported,
		attrRepoPath.String(filePath), attrTransformID.String(string(t.ID)))
	m.recordDefinitionRender(ctx, t.ID, filePath, blobSHA)
	if t.wantedDisplayName != "" {
		m.setPendingDisplayName(ctx, t.ID, t.wantedDisplayName)
	}
	taken.add(t.ID, t.Name)
	trackedNames[t.Name] = true
	taken.displayNames[t.DisplayName] = true
	return true, nil
}

// parseImportableTransformation strictly parses a repo file into a new
// transformation row. It returns nil with a user-facing reason the file cannot
// be imported, or nil with an empty reason when the file is the untracked
// render of a transformation that has its row. A trigger-pipeline lookup
// failure other than not-found is a real error and aborts the pass, exactly as
// in the adopt path.
//
// The path names the transformation: transformations/<name>.yaml, a lowercase
// DNS label; its id is minted on insert, and the display name is
// display_name:, else the name.
func (m *TransformationMirror) parseImportableTransformation(ctx context.Context, content, customerSlug, filePath string, taken importedSet[TransformationID], trackedNames map[string]bool) (*Transformation, string, error) {
	name := fileStem(transformationsDir, filePath)
	if skip, reason := importTransformationIdentity(name, taken, trackedNames); skip {
		return nil, reason, nil
	}
	f, reason, err := parseTransformationFile(content)
	if err != nil || reason != "" {
		return nil, reason, err
	}
	trigger, reason, err := m.fileRepoAndTrigger(ctx, f, customerSlug)
	if err != nil || reason != "" {
		return nil, reason, err
	}
	schemas, reason, err := m.importSchemas(ctx, content, f.Schemas, customerSlug)
	if err != nil || reason != "" {
		return nil, reason, err
	}

	displayName, wanted := importedDisplayName(f.displayName(), name, taken.displayNames)
	t := &Transformation{
		CustomerSlug:             customerSlug,
		Name:                     name,
		DisplayName:              displayName,
		RepoURL:                  f.RepoURL,
		RepoRef:                  cmp.Or(f.RepoRef, "main"),
		Schedule:                 trimSchedule(f.Schedule),
		TriggerAfterPipelineID:   trigger.id,
		TriggerAfterPipelineName: trigger.name,
		DBTSelector:              f.DBTSelector,
		Enabled:                  f.Enabled,
		Schemas:                  schemas,
		wantedDisplayName:        wanted,
	}
	// The repo carries no creation time, and reconstructing one from git
	// history would cost a call per file for a display-only field.
	t.CreatedAt = time.Now()
	t.UpdatedAt = t.CreatedAt
	return t, "", nil
}

// importedDisplayName is the display name an imported file gets, and the one
// it waits for. Display names are unique (as names were before migration
// 000018): one already taken, or none, shows the name instead; a taken one is
// tried again after this pass's deletions (pendingDisplayNames).
func importedDisplayName(fromFile, name string, taken map[string]bool) (displayName, wanted string) {
	if fromFile != "" && !taken[fromFile] {
		return fromFile, ""
	}
	if fromFile != name {
		wanted = fromFile
	}
	return name, wanted
}

// importTransformationIdentity checks the file's name. skip says not
// to import it: with a reason, a refusal; without one, the file of a
// transformation that already has its row.
func importTransformationIdentity(name string, taken importedSet[TransformationID], trackedNames map[string]bool) (skip bool, reason string) {
	if name == "" {
		return true, nestedFileMsg("transformation", transformationsDir)
	}
	if !ValidResourceName(name) {
		return true, "the file name is not a valid transformation name: rename it to 1 to 63 lowercase letters, digits and '-', starting and ending with a letter or digit"
	}
	if taken.names[name] {
		if !trackedNames[name] {
			return true, "" // that transformation's own file, without render bookkeeping
		}
		return true, fmt.Sprintf("another transformation already has the name %q", name)
	}
	return false, ""
}

// importSchemas checks a file's schemas for import. A clash with a pipeline
// is refused only in a file written by hand, as for pipelines
// (checkImportedDataset): a rendered file is a transformation that existed,
// and refusing it would lose it. The reconcile pass grants nothing on a clash
// either way.
func (m *TransformationMirror) importSchemas(ctx context.Context, content string, raw []string, customerSlug string) ([]string, string, error) {
	if !strings.HasPrefix(content, pipelineFileHeader) {
		return m.fileSchemas(ctx, raw, nil, customerSlug)
	}
	schemas, err := NormalizeSchemas(raw)
	if err != nil {
		return nil, "the file's schemas are not valid: " + err.Error(), nil
	}
	return schemas, "", nil
}

// fileRepoAndTrigger checks the file's schedule (validateTransformationSchedule)
// and repo_url (validateRepoURL) and resolves its trigger_after_pipeline, for
// the import and adopt paths alike: a file edited in the repository is held
// to the rules a Console save is.
func (m *TransformationMirror) fileRepoAndTrigger(ctx context.Context, f transformationFile, customerSlug string) (triggerPipeline, string, error) {
	if err := validateTransformationSchedule(f.Schedule); err != nil {
		return triggerPipeline{}, "the file's schedule is not valid: " + strings.TrimRight(err.Error(), ". "), nil
	}
	if validateRepoURL(f.RepoURL) != nil {
		return triggerPipeline{}, "the file's repo_url is not an https:// URL", nil
	}
	return m.importableTrigger(ctx, f.TriggerAfterPipeline, customerSlug)
}

// triggerPipeline is the pipeline a file's trigger_after_pipeline resolved
// to; zero for none.
type triggerPipeline struct {
	id   PipelineID
	name string
}

// importableTrigger resolves the file's trigger_after_pipeline, the pipeline's
// name (since step 8 of workspace as code, never its id). The pipeline
// import runs first in the same sweep, so a chained pipeline is normally
// already there; a missing one would violate the FK, and a cross-tenant one is
// refused for the same reason the adopt path refuses it.
func (m *TransformationMirror) importableTrigger(ctx context.Context, ref, customerSlug string) (triggerPipeline, string, error) {
	if ref == "" {
		return triggerPipeline{}, "", nil
	}
	const missing = "the file's trigger_after_pipeline names no pipeline of this workspace (use the file name of pipelines/<name>.yaml without .yaml)"
	if !ValidPipelineName(ref) {
		return triggerPipeline{}, missing, nil
	}
	p, err := m.Pipelines.GetPipelineByName(ctx, customerSlug, ref)
	if errors.Is(err, ErrPipelineNotFound) {
		return triggerPipeline{}, missing, nil
	}
	if err != nil {
		return triggerPipeline{}, "", fmt.Errorf("get trigger pipeline: %w", err)
	}
	return triggerPipeline{p.ID, p.Name}, "", nil
}

// refuseImport is reportImportSkip for a file its schema refuses, which also
// raises a notification (see PipelineMirror.importFile).
func (m *TransformationMirror) refuseImport(ctx context.Context, client RepoFileClient, customerSlug, filePath, blobSHA, reason string) {
	if !m.importSkips.firstReport(filePath, blobSHA) {
		return
	}
	recordGitRefusal(ctx, client, customerSlug, gitImportRefused, transformationsRepo, filePath, "", blobSHA, "invalid_argument")
	if m.Logger != nil {
		m.Logger.WarnContext(ctx, "transformation file not imported", "path", filePath, "reason", reason)
	}
	if m.Notifications == nil {
		return
	}
	n := Notification{
		CustomerSlug: customerSlug,
		Type:         "info",
		Title:        "Transformation file could not be added",
		Body:         fmt.Sprintf("%s in your workspace repo was not added to the Console: %s. Fix the file and commit it again.", filePath, reason),
		Link:         "/transformations",
	}
	if err := m.Notifications.Notify(ctx, n); err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "notify refused import", "path", filePath, "err", err)
	}
}

func (m *TransformationMirror) reportImportSkip(ctx context.Context, client RepoFileClient, customerSlug, filePath, blobSHA, reason string) {
	if reason == "" || !m.importSkips.firstReport(filePath, blobSHA) {
		return
	}
	if client != nil {
		recordGitRefusal(ctx, client, customerSlug, gitImportRefused, transformationsRepo, filePath, "", blobSHA, "invalid_argument")
	}
	if m.Logger != nil {
		m.Logger.WarnContext(ctx, "transformation file not imported", "path", filePath, "reason", reason)
	}
}
