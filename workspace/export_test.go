package workspace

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
