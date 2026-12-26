package workspace

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// A definition file written through BoxRepoService (boxrepo_pipelines.go) is
// a git push the adopt pass takes in at once. Under the saves lock — which
// every API save and every sweep takes too, so nothing that holds it can
// fall between the check, the commit and the adoption — the write is:
//
//  1. checked as the pass would check the file once committed: an edit of a
//     pipeline's file as adoptDefinition does, a new file as the restore and
//     import passes do (the published schema, the source_config validators,
//     the dataset, credential and connection rules), and refused with the
//     reason the pass would have put in a notification;
//  2. held to the version it names, for an existing pipeline's file;
//  3. committed, the blob sha guarding the file as in any write;
//  4. taken in by AdoptCustomer, the pass the sweep runs.

// PipelineDefinitionVersion implements PipelineDefinitionWriter.
func (m *PipelineMirror) PipelineDefinitionVersion(ctx context.Context, customerSlug, filePath string) (PipelineID, int64, bool, error) {
	if m.DefinitionRenders == nil {
		return "", 0, false, nil
	}
	p, err := m.definitionOwner(ctx, customerSlug, filePath)
	if err != nil || p == nil {
		return "", 0, false, err
	}
	return p.ID, p.Version, true, nil
}

// definitionOwner is the live pipeline whose rendered file is filePath, or
// nil.
func (m *PipelineMirror) definitionOwner(ctx context.Context, customerSlug, filePath string) (*Pipeline, error) {
	renders, err := m.DefinitionRenders.GetPipelineDefinitionRenders(ctx, customerSlug)
	if err != nil {
		return nil, fmt.Errorf("get definition renders: %w", err)
	}
	for id, row := range renders {
		if row.Path != filePath {
			continue
		}
		p, err := m.Pipelines.GetPipeline(ctx, id)
		if errors.Is(err, ErrPipelineNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("get pipeline %s: %w", id, err)
		}
		return p, nil
	}
	return nil, nil
}

// WritePipelineDefinition implements PipelineDefinitionWriter.
func (m *PipelineMirror) WritePipelineDefinition(ctx context.Context, customerSlug string, w PipelineDefinitionWrite) (PipelineDefinitionWriteResult, error) {
	client, _, ok, err := m.clientFor(ctx, customerSlug)
	if err != nil {
		return PipelineDefinitionWriteResult{}, err
	}
	if !ok || m.DefinitionRenders == nil {
		// Without the render bookkeeping the adopt pass cannot tell an edit
		// from its own rendering: nothing written here would be taken in.
		return PipelineDefinitionWriteResult{}, ErrBoxRepoUnavailable
	}
	ctx, unlock := m.Schemas.HoldSaves(ctx)
	defer unlock()

	st, err := m.loadAdoptState(ctx, client, customerSlug)
	if err != nil {
		return PipelineDefinitionWriteResult{}, err
	}
	before, tracked := renderAt(st.renders, w.Path)
	if err := m.checkDefinitionWrite(ctx, customerSlug, w, st, before, tracked); err != nil {
		return PipelineDefinitionWriteResult{}, err
	}

	put, err := w.Commit(ctx)
	if err != nil {
		return PipelineDefinitionWriteResult{}, err
	}
	res := PipelineDefinitionWriteResult{RepoPutResult: put}
	// Committed: from here on nothing fails the write. What the pass did not
	// finish, the sweep does, as it would for a push; the pass may still
	// have taken the file in before it failed, so the result is read anyway.
	if err := m.AdoptCustomer(ctx, customerSlug); err != nil {
		m.warn(ctx, "adopt a written pipeline file", w.Path, err)
	}
	out, err := m.adoptedWrite(ctx, customerSlug, w.Path, before, res)
	if err != nil {
		m.warn(ctx, "read back a written pipeline file", w.Path, err)
		return res, nil
	}
	return out, nil
}

func (m *PipelineMirror) warn(ctx context.Context, msg, filePath string, err error) {
	if m.Logger != nil {
		m.Logger.WarnContext(ctx, msg, "path", filePath, "err", err)
	}
}

// renderAt is the render row of the file at filePath, if any.
func renderAt(renders map[PipelineID]PipelineDefinitionRender, filePath string) (PipelineDefinitionRender, bool) {
	for _, row := range renders {
		if row.Path == filePath {
			return row, true
		}
	}
	return PipelineDefinitionRender{}, false
}

// checkDefinitionWrite refuses w as the adopt pass would once it is
// committed, or for a stale version; nil lets it be committed. It writes
// nothing.
func (m *PipelineMirror) checkDefinitionWrite(ctx context.Context, customerSlug string, w PipelineDefinitionWrite, st *pipelineAdoptState, row PipelineDefinitionRender, tracked bool) error {
	var owner *Pipeline
	var reason string
	var err error
	if tracked {
		owner, reason, err = m.checkEditWrite(ctx, w, st, row)
	} else {
		reason, err = m.checkNewFileWrite(ctx, customerSlug, w, st)
	}
	if err != nil {
		return err
	}
	if err := refuseDefinitionWrite(w, owner, reason); err != nil {
		return err
	}
	var view agentView
	if owner != nil {
		if view, err = m.agentViewInRepo(ctx, st, w.Path, row, owner); err != nil {
			return err
		}
	}
	return refuseEnabling(w.Content, owner, view)
}

// agentViewInRepo is owner, the pipeline whose file filePath is, as the
// rule sees it for the write: it counts as enabled when its row says so and
// so does the file as it is now in the repo. A push not taken in yet that
// disables it (or deletes the file) holds until the next sweep, and a write
// made meanwhile must not undo it unseen. The file is read only when it is
// not the one the workspace last rendered or took in.
func (m *PipelineMirror) agentViewInRepo(ctx context.Context, st *pipelineAdoptState, filePath string, row PipelineDefinitionRender, owner *Pipeline) (agentView, error) {
	if !owner.Enabled {
		return agentView{}, nil
	}
	sha, inTree := st.yamlTree[filePath]
	switch {
	case !inTree:
		return agentView{rowEnabled: true, file: FileDeleted}, nil
	case sha == row.BlobSHA:
		return agentView{rowEnabled: true}, nil
	}
	content, _, err := st.client.GetContents(ctx, pipelinesRepo, filePath)
	if err != nil {
		return agentView{}, fmt.Errorf("read %s: %w", filePath, err)
	}
	// The worker reads a missing enabled as false (pipelineFile.Enabled).
	return agentView{rowEnabled: true, file: currentFileState(content, true, true, false)}, nil
}

// Messages of refuseEnabling.
const (
	msgNewFileEnabled = "a pipeline an agent creates starts disabled; a person enables it: write enabled: false in the file"
	msgEditEnables    = "this edit enables a disabled pipeline; enabling stays a person's act: keep enabled: false in the file; a person enables the pipeline in the Console"
	msgPersonEnables  = "; a person enables the pipeline in the Console"
)

// refuseEnabling holds the one rule this write path adds to a push's: it
// starts no data flow. A file written here and not on record yet (owner nil:
// an import or a restore) must say enabled: false, and an edit may not turn
// a disabled pipeline on. Everything else, a secret not entered yet or an
// existing connection named, stays as git allows it. Why: an agent acting on
// data that carries instructions must not set a new load running on its own
// (docs/mcp.md § "A pipeline as a file"). Runs on a file the checks passed,
// so it parses. view is owner as the rule sees it (agentViewInRepo).
func refuseEnabling(content string, owner *Pipeline, view agentView) error {
	doc, reason := decodeDefinition(content)
	if reason != "" {
		return &ErrInvalidSourceConfig{Field: "content", Msg: reason}
	}
	enabled, set := doc.(map[string]any)["enabled"]
	switch {
	case owner == nil && (!set || enabled != false):
		return &ErrInvalidSourceConfig{Field: "enabled", Msg: msgNewFileEnabled}
	case owner != nil && !view.enabled() && set && enabled == true:
		if view.rowEnabled {
			// The row is on, the current file is not: say why it counts as
			// off.
			return &ErrInvalidSourceConfig{Field: "enabled", Msg: view.enableRefusal("pipeline", "") + msgPersonEnables}
		}
		return &ErrInvalidSourceConfig{Field: "enabled", Msg: msgEditEnables}
	}
	return nil
}

// refuseDefinitionWrite is the refusal of a checked write: a stale version
// first (read again before fixing anything), then the adopt pass's reason.
// owner is the live pipeline whose file it is, nil for a new file.
func refuseDefinitionWrite(w PipelineDefinitionWrite, owner *Pipeline, reason string) error {
	switch {
	case owner != nil:
		if err := w.Pre.Check("pipeline", owner.Version); err != nil {
			return err
		}
	case w.Pre.Set():
		return &ErrInvalidSourceConfig{Field: "expected_version", Msg: w.Path + " is no pipeline's file yet, so a write of it names no version: leave expected_version out to create the pipeline"}
	}
	if reason != "" {
		return &ErrInvalidSourceConfig{Field: "content", Msg: "the workspace would not take this file in: " + reason}
	}
	return nil
}

// checkEditWrite is why the adopt pass would not take in w, an edit of the
// file row records, once committed, or "", and the live pipeline whose file
// it is. adoptDefinition's checks; it writes nothing.
func (m *PipelineMirror) checkEditWrite(ctx context.Context, w PipelineDefinitionWrite, st *pipelineAdoptState, row PipelineDefinitionRender) (*Pipeline, string, error) {
	current, err := m.Pipelines.GetPipeline(ctx, row.PipelineID)
	if errors.Is(err, ErrPipelineNotFound) {
		return nil, "the file belongs to a pipeline that is no longer live; bring it back or create it under another name", nil
	}
	if err != nil {
		return nil, "", fmt.Errorf("get pipeline %s: %w", row.PipelineID, err)
	}
	_, _, reason, err := m.adoptableWithConnection(ctx, st, w.Content, current)
	return current, reason, err
}

// checkNewFileWrite is checkEditWrite for a file no render row records: the
// restore and import passes' checks, in importUnrendered's order.
func (m *PipelineMirror) checkNewFileWrite(ctx context.Context, customerSlug string, w PipelineDefinitionWrite, st *pipelineAdoptState) (string, error) {
	if m.Importer == nil {
		return "this workspace does not create pipelines from new files; create the pipeline first", nil
	}
	// The header marks a file the Console rendered, which the import pass
	// lets keep a reserved dataset and its uploads id (checkImportedDataset,
	// importedUploadID). It is only text: a file written here is checked as
	// written by hand, which is stricter than the pass, never looser.
	w.Content = strings.TrimPrefix(w.Content, pipelineFileHeader)
	taken := liveImportedSet(st.pipelines)
	// importUnrendered's order: a file carrying the dlt_name of an archived
	// pipeline (or of a live one whose file is gone) brings that row back.
	c, err := m.loadRestoreCandidates(ctx, customerSlug, st)
	if err != nil {
		return "", err
	}
	if t, ok := findRestoreTarget(w.Content, w.Path, c); ok {
		return m.checkRestoreWrite(ctx, st, t, taken)
	}
	p, reason := parseImportablePipeline(w.Content, customerSlug, w.Path, taken)
	if p == nil {
		if reason == "" {
			// A live pipeline of that name with no rendered file on record:
			// the import pass leaves such a file alone.
			reason = "a pipeline of this name exists but its file is not on record yet; change it with update_pipeline, which renders the file"
		}
		return reason, nil
	}
	return m.importRefusal(ctx, customerSlug, w.Path, w.Content, st, p, taken)
}

// checkRestoreWrite is the restore pass's checks of a file that brings t's
// row back.
func (m *PipelineMirror) checkRestoreWrite(ctx context.Context, st *pipelineAdoptState, t restoreTarget, taken importedSet[PipelineID]) (string, error) {
	if reason := restoreNameRefusal(t, taken); reason != "" {
		return reason, nil
	}
	current, err := m.Pipelines.GetPipelineIncludingArchived(ctx, t.row.ID)
	if err != nil {
		return "", fmt.Errorf("get pipeline %s: %w", t.row.ID, err)
	}
	_, _, reason, err := m.restorableWithConnection(ctx, st, t, current, taken)
	return reason, err
}

// adoptedWrite completes res with what the adopt pass made of the file:
// taken in when a render row now records it, refused when the row marks its
// blob refused, not taken in when neither (the pass skipped it).
func (m *PipelineMirror) adoptedWrite(ctx context.Context, customerSlug, filePath string, before PipelineDefinitionRender, res PipelineDefinitionWriteResult) (PipelineDefinitionWriteResult, error) {
	renders, err := m.DefinitionRenders.GetPipelineDefinitionRenders(ctx, customerSlug)
	if err != nil {
		return res, fmt.Errorf("get definition renders: %w", err)
	}
	row, ok := renderAt(renders, filePath)
	// A taken-in file's row records its blob, or, when the pass's converge
	// rendered the file again (a connection attached), that rendering's.
	if !ok || row.RefusedBlobSHA == res.SHA || (row.BlobSHA != res.SHA && row.BlobSHA == before.BlobSHA) {
		return res, nil
	}
	p, err := m.Pipelines.GetPipeline(ctx, row.PipelineID)
	if err != nil {
		return res, fmt.Errorf("get pipeline %s: %w", row.PipelineID, err)
	}
	res.SHA = row.BlobSHA
	res.Adopted, res.PipelineID, res.Version = true, p.ID, p.Version
	return res, nil
}
