package workspace

import (
	"context"
	"fmt"
	"time"

	"github.com/fairtier/workspace-api/core"
)

// Turning a pipeline or transformation on or off writes the flag alone:
// nothing of the stored definition is sent back or checked again, so a row
// saved before a rule existed (a display name with spaces at its ends) can
// still be stopped and started. WorkflowService.SetWorkflowEnabled is the
// same for a workflow. The agent rule is the update's (refuseAgentEnable):
// an agent may disable, never enable.

// SetPipelineEnabled sets a pipeline's enabled flag, verifying ownership.
// pre, required by the API, must be its version (*ErrVersionConflict
// otherwise). It answers with the pipeline as stored.
func (s *PipelineService) SetPipelineEnabled(ctx context.Context, callerID core.UserID, id PipelineID, enabled bool, pre Precondition) (*Pipeline, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}
	// Under the saves hold, with the adopt passes and every other save: an
	// agent's disable read here is the one a trigger then sees.
	ctx, unlock := s.Schemas.HoldSaves(ctx)
	defer unlock()
	existing, err := s.Pipelines.GetPipeline(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("get pipeline: %w", err)
	}
	if existing.CustomerSlug != ws.Slug {
		return nil, ErrPipelineNotFound
	}
	if err := pre.Check("pipeline", existing.Version); err != nil {
		return nil, err
	}
	if err := s.refuseAgentEnable(ctx, ws.Slug, existing, enabled); err != nil {
		return nil, err
	}
	version, err := s.Pipelines.SetPipelineEnabled(ctx, id, enabled, time.Now(), pre)
	if err != nil {
		return nil, fmt.Errorf("set pipeline enabled: %w", err)
	}
	if err := s.commitOrCompensate(ctx, callerID, ws.Slug, "set enabled", id, existing.Name, func(ctx context.Context) error {
		// Only over this change's own write (see finishUpdate).
		_, err := s.Pipelines.SetPipelineEnabled(ctx, id, existing.Enabled, existing.UpdatedAt, IfVersion(version))
		return err
	}); err != nil {
		return nil, err
	}
	return s.savedPipeline(ctx, id)
}

// SetTransformationEnabled is SetPipelineEnabled for a transformation.
func (s *TransformationService) SetTransformationEnabled(ctx context.Context, callerID core.UserID, id TransformationID, enabled bool, pre Precondition) (*Transformation, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}
	ctx, unlock := s.Schemas.HoldSaves(ctx)
	defer unlock()
	existing, err := s.Transformations.GetTransformation(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("get transformation: %w", err)
	}
	if existing.CustomerSlug != ws.Slug {
		return nil, ErrTransformationNotFound
	}
	if err := pre.Check("transformation", existing.Version); err != nil {
		return nil, err
	}
	if err := s.refuseAgentEnable(ctx, ws.Slug, existing, enabled); err != nil {
		return nil, err
	}
	version, err := s.Transformations.SetTransformationEnabled(ctx, id, enabled, time.Now(), pre)
	if err != nil {
		return nil, fmt.Errorf("set transformation enabled: %w", err)
	}
	if err := s.commitOrCompensate(ctx, callerID, ws.Slug, "set enabled", id, existing.Name, func(ctx context.Context) error {
		_, err := s.Transformations.SetTransformationEnabled(ctx, id, existing.Enabled, existing.UpdatedAt, IfVersion(version))
		return err
	}); err != nil {
		return nil, err
	}
	return s.savedTransformation(ctx, id)
}
