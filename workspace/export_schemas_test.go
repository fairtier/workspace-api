package workspace

import "context"

// SetAfterSave lets tests wait for a background reconcile pass.
func SetAfterSave(s *TransformationSchemas, f func()) { s.afterSave = f }

// SavedPipeline, SavedTransformation and SavedWorkflow mark ctx as the
// converge of that resource's save, as the services do.
func SavedPipeline(ctx context.Context, id PipelineID, name string) context.Context {
	return withSavedResource(ctx, planePipelines, string(id), name)
}

func SavedTransformation(ctx context.Context, id TransformationID, name string) context.Context {
	return withSavedResource(ctx, planeTransformations, string(id), name)
}

func SavedWorkflow(ctx context.Context, id WorkflowID, name string) context.Context {
	return withSavedResource(ctx, planeWorkflows, string(id), name)
}
