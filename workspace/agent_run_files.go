package workspace

import (
	"context"
	"errors"
	"fmt"
)

// An agent's trigger is held to the file as well as the row. A person's
// push that disables a pipeline, workflow or transformation (or deletes its
// file) is in git at once but in the row only after the adopt sweep takes
// it in, minutes later; a trigger that read the row alone would run it once
// more in between. So an agent's trigger, under the saves hold the adopt
// pass takes too, also reads the resource's file on the default branch and
// counts it as enabled only when both say so: the rule of the file guards
// (agent_definition_write.go), the same states, the same reading of a
// missing enabled. A person's "Run now" reads the row only, as before.

// PipelineFileStates reads a pipeline's definition file for an agent's
// trigger. PipelineMirror implements it.
type PipelineFileStates interface {
	PipelineFileState(ctx context.Context, customerSlug string, p *Pipeline) (DefinitionFileState, error)
}

// WorkflowFileStates reads a workflow's definition file for an agent's
// trigger. WorkflowMirror implements it.
type WorkflowFileStates interface {
	WorkflowFileState(ctx context.Context, customerSlug string, w *Workflow) (DefinitionFileState, error)
}

// TransformationFileStates reads a transformation's definition file for an
// agent's trigger. TransformationMirror implements it.
type TransformationFileStates interface {
	TransformationFileState(ctx context.Context, customerSlug string, t *Transformation) (DefinitionFileState, error)
}

// renderedFileState reads the file the workspace rendered at filePath (a
// render row exists) on the default branch. dflt is the kind's reading of a
// missing enabled.
func renderedFileState(ctx context.Context, client RepoFileClient, repo, filePath string, dflt bool) (DefinitionFileState, error) {
	content, _, err := client.GetContents(ctx, repo, filePath)
	if errors.Is(err, ErrRepoFileNotFound) {
		return FileDeleted, nil
	}
	if err != nil {
		return FileLeavesEnabled, fmt.Errorf("read %s: %w", filePath, err)
	}
	return currentFileState(content, true, true, dflt), nil
}

// PipelineFileState implements PipelineFileStates. A workspace out of
// mirror scope, or a pipeline never rendered, has no file the adopt pass
// reads: the row decides.
func (m *PipelineMirror) PipelineFileState(ctx context.Context, customerSlug string, p *Pipeline) (DefinitionFileState, error) {
	if m.DefinitionRenders == nil {
		return FileLeavesEnabled, nil
	}
	client, _, ok, err := m.clientFor(ctx, customerSlug)
	if err != nil || !ok {
		return FileLeavesEnabled, err
	}
	rows, err := m.DefinitionRenders.GetPipelineDefinitionRenders(ctx, customerSlug)
	if err != nil {
		return FileLeavesEnabled, fmt.Errorf("get definition renders: %w", err)
	}
	row, rendered := rows[p.ID]
	if !rendered {
		return FileLeavesEnabled, nil
	}
	// The worker reads a missing enabled as false (pipelineFile.Enabled).
	return renderedFileState(ctx, client, pipelinesRepo, row.Path, false)
}

// WorkflowFileState implements WorkflowFileStates, as PipelineFileState.
func (m *WorkflowMirror) WorkflowFileState(ctx context.Context, customerSlug string, w *Workflow) (DefinitionFileState, error) {
	rows, err := m.definitionRenderRows(ctx, customerSlug)
	if err != nil {
		return FileLeavesEnabled, err
	}
	row, rendered := rows[w.ID]
	if !rendered {
		return FileLeavesEnabled, nil
	}
	client, _, ok, err := boxMirrorClientFor(ctx, m.Workspaces, m.Credentials, m.NewClient, customerSlug, m.Logger)
	if err != nil || !ok {
		return FileLeavesEnabled, err
	}
	return renderedFileState(ctx, client, transformationsRepo, row.Path, true)
}

// TransformationFileState implements TransformationFileStates, as
// PipelineFileState.
func (m *TransformationMirror) TransformationFileState(ctx context.Context, customerSlug string, t *Transformation) (DefinitionFileState, error) {
	rows, err := m.definitionRenderRows(ctx, customerSlug)
	if err != nil {
		return FileLeavesEnabled, err
	}
	row, rendered := rows[t.ID]
	if !rendered {
		return FileLeavesEnabled, nil
	}
	client, _, ok, err := boxMirrorClientFor(ctx, m.Workspaces, m.Credentials, m.NewClient, customerSlug, m.Logger)
	if err != nil || !ok {
		return FileLeavesEnabled, err
	}
	return renderedFileState(ctx, client, transformationsRepo, row.Path, false)
}

// An agent's save is held to the file too. A save that leaves a resource
// enabled re-renders its file with enabled: true, so an update that keeps
// the row's enabled over a disable a person pushed and the sweep has not
// taken in would undo that push unseen. An agent's update (and
// SetWorkflowEnabled) that leaves enabled on therefore needs both the row
// and the file to say enabled, as its file writes and its triggers do.

// agentSaveVerdict refuses an agent's save of a resource of kind that
// leaves it enabled (now) or not, given its file's state st as read with
// err: a failed read refuses too, a deleted file refuses any save (it would
// be rendered again), and a file that otherwise disables refuses a save
// that leaves it enabled.
func agentSaveVerdict(kind string, st DefinitionFileState, err error, now bool) error {
	switch {
	case err != nil:
		return fmt.Errorf("read the %s's file: %w", kind, err)
	case st == FileDeleted:
		// Saving it, enabled or not, would put back the file a person
		// deleted.
		return &ErrAgentMayNotStart{Msg: "this " + kind + " counts as disabled: " + st.clause(kind) + "; an agent's save may not leave it enabled or render its file again: a person settles the delete in the Console"}
	case now && st.Disables():
		return &ErrAgentMayNotStart{Msg: "this " + kind + " counts as disabled: " + st.clause(kind) + "; an agent's save may not leave it enabled: save it with enabled false, and a person enables it in the Console"}
	}
	return nil
}

// refuseAgentEnable refuses an agent's save that takes p's enabled to now
// (agentcall.go: a disabled row may not be turned on; agentSaveVerdict: an
// enabled row whose file disables it may not be kept on, and a deleted file
// is not rendered again by any save).
func (s *PipelineService) refuseAgentEnable(ctx context.Context, customerSlug string, p *Pipeline, now bool) error {
	if err := agentMayNotEnable(ctx, p.Enabled, now, msgAgentEnables); err != nil || !IsAgentCall(ctx) || s.FileStates == nil {
		return err
	}
	st, err := s.FileStates.PipelineFileState(ctx, customerSlug, p)
	return agentSaveVerdict("pipeline", st, err, now)
}

// refuseAgentEnable is PipelineService.refuseAgentEnable for a workflow.
func (s *WorkflowService) refuseAgentEnable(ctx context.Context, customerSlug string, w *Workflow, now bool) error {
	if err := agentMayNotEnable(ctx, w.Enabled, now, msgAgentEnablesWorkflow); err != nil || !IsAgentCall(ctx) || s.FileStates == nil {
		return err
	}
	st, err := s.FileStates.WorkflowFileState(ctx, customerSlug, w)
	return agentSaveVerdict("workflow", st, err, now)
}

// refuseAgentEnable is PipelineService.refuseAgentEnable for a
// transformation. No MCP tool updates one; the rule holds anyway.
func (s *TransformationService) refuseAgentEnable(ctx context.Context, customerSlug string, t *Transformation, now bool) error {
	if err := agentMayNotEnable(ctx, t.Enabled, now, msgAgentEnablesTransformation); err != nil || !IsAgentCall(ctx) || s.FileStates == nil {
		return err
	}
	st, err := s.FileStates.TransformationFileState(ctx, customerSlug, t)
	return agentSaveVerdict("transformation", st, err, now)
}

// refuseAgentRunSteps refuses an agent's run of w when a step's pipeline or
// transformation counts as disabled by the same rule: its row, or its file
// on the default branch. The worker fails a step whose row is disabled but
// reads no file, so a step a person disabled in git, not yet swept, would
// otherwise run. The refusal names the step. A person's run is not held to
// it (the worker's step rule stands).
func (s *WorkflowService) refuseAgentRunSteps(ctx context.Context, customerSlug string, w *Workflow) error {
	if !IsAgentCall(ctx) {
		return nil
	}
	for i, step := range w.Steps {
		kind, name, enabled, st, err := s.stepState(ctx, customerSlug, step)
		if err != nil {
			return fmt.Errorf("read step %d (%s %s): %w", i+1, kind, name, err)
		}
		switch {
		case !enabled:
			return &ErrAgentMayNotStart{Msg: fmt.Sprintf("step %d runs %s %s, which is disabled; an agent runs a workflow only when every step's target is enabled, and a person enables it in the Console", i+1, kind, name)}
		case st.Disables():
			return &ErrAgentMayNotStart{Msg: fmt.Sprintf("step %d runs %s %s, which counts as disabled: %s; an agent runs a workflow only when every step's target is enabled in its row and its file", i+1, kind, name, st.clause(kind))}
		}
	}
	return nil
}

// stepState reads a step's target: its kind and name, its row's enabled and
// (when enabled and readable) its file's state.
func (s *WorkflowService) stepState(ctx context.Context, customerSlug string, step WorkflowStep) (kind, name string, enabled bool, st DefinitionFileState, err error) {
	if step.Kind == StepKindPipeline {
		p, err := s.Pipelines.GetPipeline(ctx, step.PipelineID)
		if err != nil {
			return "pipeline", step.RefName, false, FileLeavesEnabled, err
		}
		if !p.Enabled || s.PipelineFileStates == nil {
			return "pipeline", p.Name, p.Enabled, FileLeavesEnabled, nil
		}
		st, err := s.PipelineFileStates.PipelineFileState(ctx, customerSlug, p)
		return "pipeline", p.Name, true, st, err
	}
	t, err := s.Transformations.GetTransformation(ctx, step.TransformationID)
	if err != nil {
		return "transformation", step.RefName, false, FileLeavesEnabled, err
	}
	if !t.Enabled || s.TransformationFileStates == nil {
		return "transformation", t.Name, t.Enabled, FileLeavesEnabled, nil
	}
	st, err = s.TransformationFileStates.TransformationFileState(ctx, customerSlug, t)
	return "transformation", t.Name, true, st, err
}

// An agent's save converges the whole repo of its kind: every resource's
// file is rendered from its row, and a file that drifted is overwritten.
// The adopt pass the converge runs first takes a pushed change in when it
// can; one it refuses (enabled: off, or a disable pushed with an invalid
// edit of another field) stays in git, and the converge would put
// enabled: true back over it. So before an agent's converge writes
// anything, every enabled resource's file must not count as a disable;
// otherwise the save is refused (and its row compensated back), naming the
// resource. The saved resource itself is one of them: a save that leaves it
// enabled over its own pending disable is refused earlier
// (refuseAgentEnable), one that disables it is no longer enabled here.

// renderedResource is one resource a converge renders, as the check reads
// it.
type renderedResource struct {
	kind, name string
	// path and renderSHA are its render row's; path "" when it has none
	// (never rendered: the adopt pass does not read its file either).
	path, renderSHA string
	enabled         bool
	// dflt is the kind's reading of a missing enabled.
	dflt bool
	// waits: its file is missing and the converge leaves it so
	// (waitsOnReference: a deletion refused while something names it).
	waits bool
}

// refuseAgentConvergeOverDisables refuses an agent's converge of repo when
// a resource enabled in its row has a file that counts as a disable. Only a
// file that is not the one last rendered or taken in is read.
func refuseAgentConvergeOverDisables(ctx context.Context, client RepoFileClient, repo string, rs []renderedResource) error {
	if !IsAgentCall(ctx) {
		return nil
	}
	var tree map[string]string
	for _, r := range rs {
		if !r.enabled || r.path == "" || r.waits {
			continue
		}
		if tree == nil {
			var err error
			if tree, err = treeSHAs(ctx, client, repo); err != nil {
				return err
			}
		}
		st, err := driftedFileState(ctx, client, repo, tree, r)
		if err != nil {
			return err
		}
		if st.Disables() {
			return &ErrAgentMayNotStart{Msg: fmt.Sprintf("this save would re-render %s %s, which counts as disabled: %s; an agent saves nothing that re-renders it until the sweep takes the change in or a person settles it in the Console", r.kind, r.name, st.clause(r.kind))}
		}
	}
	return nil
}

// treeSHAs is repo's tree, path to blob sha.
func treeSHAs(ctx context.Context, client RepoFileClient, repo string) (map[string]string, error) {
	entries, err := client.ListTree(ctx, repo)
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", repo, err)
	}
	tree := make(map[string]string, len(entries))
	for _, e := range entries {
		tree[e.Path] = e.SHA
	}
	return tree, nil
}

// driftedFileState is r's file's state; a file that is the one last
// rendered or taken in leaves it enabled unread.
func driftedFileState(ctx context.Context, client RepoFileClient, repo string, tree map[string]string, r renderedResource) (DefinitionFileState, error) {
	sha, inTree := tree[r.path]
	switch {
	case !inTree:
		return FileDeleted, nil
	case sha == r.renderSHA:
		return FileLeavesEnabled, nil
	}
	return renderedFileState(ctx, client, repo, r.path, r.dflt)
}

// convergeRenderRows is the render rows a converge reads, after the agent
// check (refuseAgentConvergeOverDisables).
func (m *PipelineMirror) convergeRenderRows(ctx context.Context, client RepoFileClient, customerSlug string, ps []Pipeline) (map[PipelineID]PipelineDefinitionRender, error) {
	rows, err := m.definitionRenderRows(ctx, customerSlug)
	if err != nil {
		return nil, err
	}
	return rows, refuseAgentConvergeOverDisables(ctx, client, pipelinesRepo, renderedPipelines(ctx, m.Importer != nil, ps, rows))
}

// convergeRenderRows is PipelineMirror.convergeRenderRows for workflows.
func (m *WorkflowMirror) convergeRenderRows(ctx context.Context, client RepoFileClient, customerSlug string, ws []Workflow) (map[WorkflowID]WorkflowDefinitionRender, error) {
	rows, err := m.definitionRenderRows(ctx, customerSlug)
	if err != nil {
		return nil, err
	}
	return rows, refuseAgentConvergeOverDisables(ctx, client, transformationsRepo, renderedWorkflows(ws, rows))
}

// convergeRenderRows is PipelineMirror.convergeRenderRows for
// transformations.
func (m *TransformationMirror) convergeRenderRows(ctx context.Context, client RepoFileClient, customerSlug string, ts []Transformation) (map[TransformationID]TransformationDefinitionRender, error) {
	rows, err := m.definitionRenderRows(ctx, customerSlug)
	if err != nil {
		return nil, err
	}
	return rows, refuseAgentConvergeOverDisables(ctx, client, transformationsRepo, renderedTransformations(ctx, m.Importer != nil, ts, rows))
}

func renderedPipelines(ctx context.Context, importing bool, ps []Pipeline, rows map[PipelineID]PipelineDefinitionRender) []renderedResource {
	out := make([]renderedResource, 0, len(ps))
	for _, p := range ps {
		row := rows[p.ID]
		out = append(out, renderedResource{
			kind: "pipeline", name: p.Name, path: row.Path, renderSHA: row.BlobSHA, enabled: p.Enabled,
			waits: waitsOnReference(ctx, importing, planePipelines, string(p.ID), row.DeletionRefused),
		})
	}
	return out
}

func renderedWorkflows(ws []Workflow, rows map[WorkflowID]WorkflowDefinitionRender) []renderedResource {
	out := make([]renderedResource, 0, len(ws))
	for _, w := range ws {
		row := rows[w.ID]
		out = append(out, renderedResource{kind: "workflow", name: w.Name, path: row.Path, renderSHA: row.BlobSHA, enabled: w.Enabled, dflt: true})
	}
	return out
}

func renderedTransformations(ctx context.Context, importing bool, ts []Transformation, rows map[TransformationID]TransformationDefinitionRender) []renderedResource {
	out := make([]renderedResource, 0, len(ts))
	for _, t := range ts {
		row := rows[t.ID]
		out = append(out, renderedResource{
			kind: "transformation", name: t.Name, path: row.Path, renderSHA: row.BlobSHA, enabled: t.Enabled,
			waits: waitsOnReference(ctx, importing, planeTransformations, string(t.ID), row.DeletionRefused),
		})
	}
	return out
}
