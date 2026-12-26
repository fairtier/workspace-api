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
