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

// agentSaveVerdict refuses an agent's save that leaves a resource of kind
// enabled, its row enabled, given its file's state st as read with err: a
// failed read refuses too.
func agentSaveVerdict(kind string, st DefinitionFileState, err error) error {
	switch {
	case err != nil:
		return fmt.Errorf("read the %s's file: %w", kind, err)
	case st.Disables():
		return &ErrAgentMayNotStart{Msg: "this " + kind + " counts as disabled: " + st.clause(kind) + "; an agent's save may not leave it enabled: save it with enabled false, and a person enables it in the Console"}
	}
	return nil
}

// refuseAgentEnable refuses an agent's save that takes p's enabled to now
// (agentcall.go: a disabled row may not be turned on; agentSaveVerdict: an
// enabled row whose file disables it may not be kept on).
func (s *PipelineService) refuseAgentEnable(ctx context.Context, customerSlug string, p *Pipeline, now bool) error {
	if err := agentMayNotEnable(ctx, p.Enabled, now, msgAgentEnables); err != nil || !IsAgentCall(ctx) || !now || s.FileStates == nil {
		return err
	}
	st, err := s.FileStates.PipelineFileState(ctx, customerSlug, p)
	return agentSaveVerdict("pipeline", st, err)
}

// refuseAgentEnable is PipelineService.refuseAgentEnable for a workflow.
func (s *WorkflowService) refuseAgentEnable(ctx context.Context, customerSlug string, w *Workflow, now bool) error {
	if err := agentMayNotEnable(ctx, w.Enabled, now, msgAgentEnablesWorkflow); err != nil || !IsAgentCall(ctx) || !now || s.FileStates == nil {
		return err
	}
	st, err := s.FileStates.WorkflowFileState(ctx, customerSlug, w)
	return agentSaveVerdict("workflow", st, err)
}

// refuseAgentEnable is PipelineService.refuseAgentEnable for a
// transformation. No MCP tool updates one; the rule holds anyway.
func (s *TransformationService) refuseAgentEnable(ctx context.Context, customerSlug string, t *Transformation, now bool) error {
	if err := agentMayNotEnable(ctx, t.Enabled, now, msgAgentEnablesTransformation); err != nil || !IsAgentCall(ctx) || !now || s.FileStates == nil {
		return err
	}
	st, err := s.FileStates.TransformationFileState(ctx, customerSlug, t)
	return agentSaveVerdict("transformation", st, err)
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
