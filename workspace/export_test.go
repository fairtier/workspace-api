package workspace

import "context"

// WaitRecorded blocks until the pre-write record of path, if one is being
// taken, is stored.
func (s *DashboardService) WaitRecorded(path string) {
	s.priorMu.Lock()
	ch := s.pending[path]
	s.priorMu.Unlock()
	if ch != nil {
		<-ch
	}
}

// WithSavedPipeline marks ctx as the save of pipeline id/name, as
// PipelineService does around its commit.
func WithSavedPipeline(ctx context.Context, id, name string) context.Context {
	return withSavedResource(ctx, planePipelines, id, name)
}
