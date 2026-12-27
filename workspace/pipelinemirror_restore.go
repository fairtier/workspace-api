package workspace

import (
	"context"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"
)

// Archive is reversible by dlt_name (workspace as code, "Rename, delete,
// archive"). dlt_name is a pipeline's data identity: dlt's working directory
// and the load state restored from the lake are kept under it, and an
// archived pipeline keeps it reserved. So a definition file the database does
// not track, carrying the dlt_name of
//
//   - an archived pipeline, un-archives that row under the file's name: the
//     file came back (a revert), or came back under another path;
//   - a live pipeline whose own file is gone from the tree, moves that row to
//     the file's name: the file was moved (git mv).
//
// Either way the row keeps its id, run history and load state, and takes the
// file's definition, checked as an adopted edit is. This runs before the
// import pass, which would refuse such a file (the dlt_name is taken), and
// before deletions are adopted (adoptDeletions), which would otherwise
// archive a moved file's pipeline and then refuse to bring it back under a
// dlt_name the archive still holds. A copy, where the old file is still
// there, is neither: the import pass refuses it.
//
// Like the import pass it creates live pipelines out of files, so it runs
// only where the import pass does (Importer wired, the box), under the
// HoldSaves the adopt pass already holds.

// restoreCandidates indexes the rows a file can bring back by dlt_name.
type restoreCandidates struct {
	archived map[string]Pipeline // dlt_name → archived row
	moved    map[string]Pipeline // dlt_name → live row whose file is gone
}

func (m *PipelineMirror) loadRestoreCandidates(ctx context.Context, customerSlug string, st *pipelineAdoptState) (restoreCandidates, error) {
	c := restoreCandidates{archived: map[string]Pipeline{}, moved: map[string]Pipeline{}}
	archived, err := m.Pipelines.ListArchivedPipelinesByCustomer(ctx, customerSlug)
	if err != nil {
		return c, fmt.Errorf("list archived pipelines: %w", err)
	}
	for _, p := range archived {
		if !st.isSaved(p.ID) {
			c.archived[p.DltName] = p
		}
	}
	for _, p := range st.pipelines {
		row, tracked := st.renders[p.ID]
		if !tracked || st.isSaved(p.ID) {
			continue // no file known for it: nothing says it moved
		}
		if _, inTree := st.yamlTree[row.Path]; !inTree {
			c.moved[p.DltName] = p
		}
	}
	return c, nil
}

// restoreUnrendered un-archives or moves the row each untracked file carries
// the dlt_name of, and returns the paths it took (or refused for good), which
// the import pass then leaves alone.
func (m *PipelineMirror) restoreUnrendered(ctx context.Context, client RepoFileClient, customerSlug string, st *pipelineAdoptState, tracked map[string]bool, taken importedSet[PipelineID]) (map[string]bool, error) {
	handled := map[string]bool{}
	c, err := m.loadRestoreCandidates(ctx, customerSlug, st)
	if err != nil {
		return nil, err
	}
	if len(c.archived) == 0 && len(c.moved) == 0 {
		return handled, nil
	}
	for _, filePath := range sortedPaths(st.yamlTree) {
		if tracked[filePath] {
			continue
		}
		took, err := m.restoreFile(ctx, client, customerSlug, filePath, st.yamlTree[filePath], st, c, taken)
		if err != nil {
			return nil, err
		}
		if took {
			handled[filePath] = true
		}
	}
	return handled, nil
}

// restoreTarget is the row an untracked file carries the dlt_name of, if it
// is one a file can bring back.
type restoreTarget struct {
	file  pipelineFile
	name  string // the file's stem
	row   Pipeline
	moved bool // a live row whose file is gone, not an archived one
}

// findRestoreTarget parses content and looks its dlt_name up. ok is false
// when the file is not this pass's: unparsable (the import pass reports it),
// or carrying no dlt_name a row can be brought back by.
func findRestoreTarget(content, filePath string, c restoreCandidates) (restoreTarget, bool) {
	var t restoreTarget
	f, reason, err := parsePipelineFile(content)
	if err != nil || reason != "" {
		return t, false
	}
	t.file = f
	t.name = strings.TrimSuffix(path.Base(filePath), ".yaml")
	dltName, ok := importedDltName(t.file.DltName, &Pipeline{Name: t.name, DisplayName: t.file.DisplayName})
	if !ok {
		return t, false
	}
	if t.row, t.moved = c.moved[dltName]; t.moved {
		return t, t.row.Name != t.name // else its own file, already at its name
	}
	t.row, ok = c.archived[dltName]
	return t, ok
}

// restoreFile brings back the row filePath carries the dlt_name of, if any.
// handled is true when the file was this pass's to decide: taken, or refused
// with a notification.
func (m *PipelineMirror) restoreFile(ctx context.Context, client RepoFileClient, customerSlug, filePath, blobSHA string, st *pipelineAdoptState, c restoreCandidates, taken importedSet[PipelineID]) (handled bool, err error) {
	content, _, err := client.GetContents(ctx, pipelinesRepo, filePath)
	if err != nil {
		return false, fmt.Errorf("get %s: %w", filePath, err)
	}
	t, ok := findRestoreTarget(content, filePath, c)
	if !ok {
		return false, nil
	}
	if reason := restoreNameRefusal(t, taken); reason != "" {
		m.refuseImport(ctx, client, customerSlug, filePath, blobSHA, reason)
		return true, nil
	}
	// The full row: the list carries no credentials, and the restored row
	// keeps the stored ones.
	current, err := m.Pipelines.GetPipelineIncludingArchived(ctx, t.row.ID)
	if errors.Is(err, ErrPipelineNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("get pipeline %s: %w", t.row.ID, err)
	}
	restored, change, reason, err := m.restorableWithConnection(ctx, st, t, current, taken)
	if err != nil {
		return false, err
	}
	if restored == nil {
		m.refuseImport(ctx, client, customerSlug, filePath, blobSHA, reason)
		return true, nil
	}
	handled, err = m.storeRestored(ctx, client, st, restored, current, filePath, blobSHA, t.moved, change, taken)
	if err == nil {
		// One file brings a row back: a second carrying the same dlt_name
		// is a copy, the import pass's to refuse.
		delete(c.moved, restored.DltName)
		delete(c.archived, restored.DltName)
	}
	return handled, err
}

// restorableWithConnection is restorablePipeline with the file's connection:
// line applied. Like an import, a name the workspace does not have is kept as
// needs connection for an archived row (which may have lost its connection
// while archived); a move is an edit of a live pipeline and refuses it.
func (m *PipelineMirror) restorableWithConnection(ctx context.Context, st *pipelineAdoptState, t restoreTarget, current *Pipeline, taken importedSet[PipelineID]) (*Pipeline, connectionChange, string, error) {
	restored, reason, err := m.restorablePipeline(ctx, t, current, taken)
	if restored == nil || err != nil {
		return nil, connectionChange{}, reason, err
	}
	ix, err := m.adoptConnections(ctx, current.CustomerSlug, st)
	if err != nil {
		return nil, connectionChange{}, "", err
	}
	change, reason := applyFileConnection(restored, restored.fileConnection, ix, t.moved)
	if reason != "" {
		return nil, connectionChange{}, reason, nil
	}
	return restored, change, "", nil
}

// restoreNameRefusal is why the file's name can't be the restored row's, or "".
func restoreNameRefusal(t restoreTarget, taken importedSet[PipelineID]) string {
	if !ValidPipelineName(t.name) {
		return "the file name is not a valid pipeline name: rename it to 1 to 63 lowercase letters, digits and '-', starting and ending with a letter or digit"
	}
	if taken.names[t.name] {
		return "it carries the dlt_name of the pipeline " + t.row.DisplayName + ", but another pipeline already has the name " + t.name + "; move the file to a name of its own to bring that pipeline back"
	}
	return ""
}

// storeRestored writes the un-archive or the move and its bookkeeping.
func (m *PipelineMirror) storeRestored(ctx context.Context, client RepoFileClient, st *pipelineAdoptState, restored, before *Pipeline, filePath, blobSHA string, moved bool, change connectionChange, taken importedSet[PipelineID]) (bool, error) {
	store, outcome, action := m.Pipelines.UnarchivePipeline, outcomeRestored, gitRestore
	if moved {
		store, outcome, action = m.Pipelines.MovePipeline, outcomeMoved, gitMove
	}
	ev, err := beginGitChange(ctx, client, restored.CustomerSlug, action, pipelinesRepo, filePath, string(restored.ID), blobSHA)
	if err != nil {
		return false, fmt.Errorf("%s %s: %w", outcome, filePath, err)
	}
	if change.attached {
		m.markRenderPending(ctx, restored.ID)
	}
	if err := store(ctx, restored); err != nil {
		if errors.Is(err, ErrPipelineAlreadyExists) || errors.Is(err, ErrPipelineNotFound) {
			ev.Finish(ctx, AuditInvalid, "already_exists", nil)
			m.refuseImport(ctx, client, restored.CustomerSlug, filePath, blobSHA, "another pipeline already has its name or display name")
			return true, nil
		}
		finishGitChange(ctx, ev, "", err)
		return false, fmt.Errorf("%s %s: %w", outcome, filePath, err)
	}
	finishGitChange(ctx, ev, "", nil)
	m.storeConnectionChange(ctx, st, restored, before.UnresolvedConnection, change)
	recordAdoption(ctx, planePipelines, outcome,
		attrRepoPath.String(filePath), attrPipelineID.String(string(restored.ID)))
	m.recordDefinitionRender(ctx, restored.ID, filePath, blobSHA)
	taken.add(restored.ID, restored.Name)
	taken.dltNames[restored.DltName] = true
	taken.displayNames[restored.DisplayName] = true
	m.importSkips.forget(filePath)
	m.notifyRestored(ctx, restored, filePath, before, moved)
	return true, nil
}

// restorablePipeline is the row a file brings back: the file's definition,
// checked as an adopted edit is, on the row's dlt_name and credentials,
// under the file's name. nil with a reason when the file can't bring it back.
func (m *PipelineMirror) restorablePipeline(ctx context.Context, t restoreTarget, current *Pipeline, taken importedSet[PipelineID]) (*Pipeline, string, error) {
	p, err := pipelineFromFile(current.ID, t.file)
	if err != nil {
		return nil, "the file's source_config cannot be read", nil
	}
	// A file_upload pipeline is rendered as the filesystem source it reads
	// its uploads with (restoreFileUpload).
	restoreFileUpload(p)
	if reason, err := m.restoredDefinitionRefusal(ctx, p, current); err != nil || reason != "" {
		return nil, reason, err
	}
	creds, err := resolveSourceCredentials(credentialRequest{
		sourceType:    p.SourceType,
		config:        p.SourceConfig,
		stored:        current.SourceCredentials,
		existing:      true,
		storedUnknown: current.CredentialsExternal,
		from:          current,
	})
	if err != nil {
		return nil, "its credentials do not fit its source_config: " + refusalReason(p.SourceType, err), nil
	}
	p.SourceCredentials = creds
	p.CustomerSlug = current.CustomerSlug
	p.Name = t.name
	p.DltName = current.DltName
	p.CreatedAt = current.CreatedAt
	p.UpdatedAt = time.Now()
	p.CredentialsExternal = current.CredentialsExternal
	p.DestinationUnverified = current.DestinationUnverified
	p.UnresolvedConnection = current.UnresolvedConnection
	p.DisplayName = restoredDisplayName(p.DisplayName, t.name, current, taken)
	// As for an adopted edit: one kept from the row may predate the rule.
	if msg := displayNameProblem(p.DisplayName); msg != "" {
		return nil, "its display name is not valid: " + msg + " (write it in a display_name: line)", nil
	}
	return p, "", nil
}

// restoredDefinitionRefusal is why the file's definition can't be the
// restored row's, or "": the checks an adopted edit gets.
func (m *PipelineMirror) restoredDefinitionRefusal(ctx context.Context, p, current *Pipeline) (string, error) {
	if p.SourceType != current.SourceType {
		return "it changes the source type of the pipeline it brings back (" + current.SourceType + ")", nil
	}
	p.Schedule = trimSchedule(p.Schedule)
	if err := validatePipelineSchedule(p.Schedule); err != nil {
		return "its schedule is not valid: " + refusalReason(p.SourceType, err), nil
	}
	if err := validatePipelineSourceConfig(p); err != nil {
		return "its source_config is not valid: " + refusalReason(p.SourceType, err), nil
	}
	if err := validateNewDatasetName(p.DatasetName, current.DatasetName); err != nil {
		return err.Error(), nil
	}
	// Also an unchanged dataset: while the pipeline was archived, a
	// transformation may have taken it as a schema.
	return m.datasetTaken(ctx, current.CustomerSlug, p.DatasetName)
}

// restoredDisplayName keeps display names unique among live pipelines: a
// file without one keeps the row's, and one another live pipeline has shows
// the name.
func restoredDisplayName(fromFile, name string, current *Pipeline, taken importedSet[PipelineID]) string {
	display := fromFile
	if display == "" {
		display = current.DisplayName
	}
	own := current.ArchivedAt == nil && display == current.DisplayName
	if taken.displayNames[display] && !own {
		return name
	}
	return display
}

// notifyRestored tells the user a file brought a pipeline back or moved it.
func (m *PipelineMirror) notifyRestored(ctx context.Context, p *Pipeline, filePath string, before *Pipeline, moved bool) {
	if m.Logger != nil {
		m.Logger.InfoContext(ctx, "pipeline restored from repo", "path", filePath, "pipeline", p.ID, "moved", moved)
	}
	if m.Notifications == nil {
		return
	}
	n := Notification{
		CustomerSlug: p.CustomerSlug,
		Type:         "info",
		Title:        "Pipeline restored from your repo",
		Body:         fmt.Sprintf("%s brought back the deleted pipeline %s, with its run history and load state.", filePath, before.DisplayName),
		Link:         "/pipelines?pipeline=" + string(p.ID),
	}
	if moved {
		n.Title = "Pipeline moved in your repo"
		n.Body = fmt.Sprintf("The pipeline %s moved from pipelines/%s.yaml to %s; it keeps its run history and load state under its new name %s.", before.DisplayName, before.Name, filePath, p.Name)
		if before.CredentialsExternal {
			n.Body += fmt.Sprintf(" Move pipelines/%s.credentials.age beside it too, if you have not.", before.Name)
		}
	}
	if err := m.Notifications.Notify(ctx, n); err != nil && m.Logger != nil {
		m.Logger.WarnContext(ctx, "notify restored pipeline", "pipeline", p.ID, "err", err)
	}
}
