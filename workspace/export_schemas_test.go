package workspace

// SetAfterSave lets tests wait for a background reconcile pass.
func SetAfterSave(s *TransformationSchemas, f func()) { s.afterSave = f }
