package workspace

import (
	"context"
	"path"
	"strings"
)

// The pipelines repo through BoxRepoService (the MCP tools read_repo_file,
// list_repo_files and write_repo_file; docs/mcp.md). The repo holds what the
// workspace renders and adopts: pipelines/<name>.yaml, the definition, and
// pipelines/<name>.credentials.age, the pipeline's credentials encrypted to
// the machine's key. Through these methods:
//
//   - every file can be listed and read but a credential file (any .age
//     file) and a dotfile (.fairtier/ among them): credentials are entered
//     with the credential tools, never as a file, and never read back;
//   - only a definition file can be written, and only as the adopt pass
//     would take it from a git push: checked first with the pass's own
//     checks (the published schema and the validators behind it), refused
//     with the pass's own reason, then committed and taken in at once by
//     the same pass, under the saves lock;
//   - nothing is deleted: a deleted definition file archives its pipeline,
//     which is the pipeline API's to do.

// PipelineDefinitionWriter checks and takes in definition files written to
// the pipelines repo (PipelineMirror implements it).
type PipelineDefinitionWriter interface {
	// PipelineDefinitionVersion is the pipeline whose definition file is
	// filePath, and its version; ok is false when the file is no live
	// pipeline's.
	PipelineDefinitionVersion(ctx context.Context, customerSlug, filePath string) (id PipelineID, version int64, ok bool, err error)
	// WritePipelineDefinition refuses w with the reason the adopt pass would
	// refuse it (*ErrInvalidSourceConfig), or with *ErrVersionConflict when
	// w.Pre no longer holds; else commits it with w.Commit and runs the
	// adopt pass, all under the saves lock.
	WritePipelineDefinition(ctx context.Context, customerSlug string, w PipelineDefinitionWrite) (PipelineDefinitionWriteResult, error)
}

// PipelineDefinitionWrite is one write of pipelines/<name>.yaml.
type PipelineDefinitionWrite struct {
	Path    string
	Content string
	// Pre, when set, is the version of the pipeline whose file this is that
	// the write was made against. A file that is no pipeline's yet (a
	// create) takes none.
	Pre Precondition
	// Commit makes the commit (the blob sha guard is its own).
	Commit func(ctx context.Context) (RepoPutResult, error)
}

// PipelineDefinitionWriteResult is what a definition write made.
type PipelineDefinitionWriteResult struct {
	// RepoPutResult is the commit; SHA is the file's blob sha now, which is
	// the workspace's own rendering when the adopt pass rewrote it.
	RepoPutResult
	// Adopted reports whether the adopt pass took the commit in. False
	// means the commit is in the repo but the pass did not finish (it is
	// logged); the next sweep takes it in, or refuses it with a
	// notification.
	Adopted bool
	// PipelineID and Version are the pipeline the file is now and its
	// version, when Adopted.
	PipelineID PipelineID
	Version    int64
}

// unreadableRepoPath reports whether a file of repo is never listed or read
// through BoxRepoService: a credential file of the pipelines repo.
func unreadableRepoPath(repo, p string) bool {
	return repo == pipelinesRepo && strings.HasSuffix(p, ".age")
}

// validateRepoRead is validateRepoPath for a read.
func validateRepoRead(repo, p string) error {
	if err := validateRepoPath(p); err != nil {
		return err
	}
	if unreadableRepoPath(repo, p) {
		return &ErrInvalidSourceConfig{Field: "path", Msg: "credential files are never read back; a pipeline's credentials are entered in the Console, and get_pipeline says which are set"}
	}
	return nil
}

// pipelineDefinitionName is the pipeline name of a definition file's path,
// pipelines/<name>.yaml directly in pipelines/.
func pipelineDefinitionName(repo, p string) (string, bool) {
	if repo != pipelinesRepo || strings.HasSuffix(p, ".credentials.age") {
		return "", false
	}
	return definitionStem(p, "pipelines/", ".yaml")
}

// validatePipelinesWrite refuses a write to the pipelines repo of anything
// but a definition file.
func validatePipelinesWrite(p string) error {
	if _, ok := pipelineDefinitionName(pipelinesRepo, p); ok {
		return nil
	}
	if strings.HasSuffix(path.Base(p), ".age") {
		return &ErrInvalidSourceConfig{Field: "path", Msg: "credential files are not written here: a pipeline's credentials are entered in the Console (reference a secret from source_config as {\"$secret\": \"<name>\"})"}
	}
	return &ErrInvalidSourceConfig{Field: "path", Msg: "only pipeline definition files can be written to the pipelines repo: pipelines/<name>.yaml, the file get_file_schema describes"}
}
