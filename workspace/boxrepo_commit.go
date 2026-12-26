package workspace

import (
	"context"
	"fmt"

	"github.com/fairtier/workspace-api/core"
)

// RepoPutResult is what a file write produced: the file's new blob sha and,
// when the Git host reports it, the commit that holds it.
type RepoPutResult struct {
	SHA       string
	CommitSHA string
}

// RepoFileCommitter is implemented by a RepoFileClient that can also report
// the commit a write made (gitea.Client). Optional, so the many RepoFileClient
// fakes and the mirrors that only need the blob sha are untouched; without it
// PutFileCommit reports an empty CommitSHA.
type RepoFileCommitter interface {
	PutContentsCommit(ctx context.Context, repo, path, content, sha, message string, author *CommitAuthor) (RepoPutResult, error)
}

// RepoWriteObserver is told about a Console or agent write to a repo file
// just before it is committed, and returns a callback for once it is (nil
// when it has nothing to do). The dashboard status check uses it to record
// which Rill resources a file defined before the write: a parse error in the
// new content deletes them, and their dependents are what the write breaks.
//
// afterCommit is always called, with "" when the commit failed. It must not
// fail or delay the save; an implementation runs its work beside the commit
// and gives up quietly.
type RepoWriteObserver interface {
	BeforeRepoWrite(ctx context.Context, repo, path string) (afterCommit func(newSHA string))
}

// PutFileCommit creates or updates one file as a commit on the default branch
// and reports the new blob sha and the commit.
func (s *BoxRepoService) PutFileCommit(ctx context.Context, callerID core.UserID, repo, filePath, content, sha, message string) (RepoPutResult, error) {
	res, err := s.PutFileChecked(ctx, callerID, repo, filePath, content, sha, message, Precondition{})
	return res.RepoPutResult, err
}

// RepoWriteResult is what PutFileChecked made: the commit, and for a
// pipeline definition file what the workspace took it in as.
type RepoWriteResult struct {
	RepoPutResult
	// Pipeline is set for a write to the pipelines repo.
	Pipeline *PipelineDefinitionWriteResult
}

// PutFileChecked is PutFileCommit with the version a pipeline definition
// file's write is made against (pre; see PipelineDefinitionWrite). A write
// to the pipelines repo goes through PipelineFiles; pre names no version
// for any other file.
func (s *BoxRepoService) PutFileChecked(ctx context.Context, callerID core.UserID, repo, filePath, content, sha, message string, pre Precondition) (RepoWriteResult, error) {
	client, slug, err := s.clientFor(ctx, callerID, repo)
	if err != nil {
		return RepoWriteResult{}, err
	}
	if err := validateRepoPath(filePath); err != nil {
		return RepoWriteResult{}, err
	}
	if message == "" {
		message = fmt.Sprintf("Update %s", filePath)
	}
	commit := func(ctx context.Context) (RepoPutResult, error) {
		return s.commitFile(ctx, client, callerID, repo, filePath, content, sha, message)
	}
	if repo != pipelinesRepo {
		if pre.Set() {
			return RepoWriteResult{}, &ErrInvalidSourceConfig{Field: "expected_version", Msg: "expected_version applies to pipeline definition files (pipelines/<name>.yaml) only; a file's own version is its sha"}
		}
		res, err := s.putOtherFile(ctx, slug, repo, filePath, content, commit)
		return RepoWriteResult{RepoPutResult: res}, err
	}
	if err := validatePipelinesWrite(filePath); err != nil {
		return RepoWriteResult{}, err
	}
	pw, err := s.PipelineFiles.WritePipelineDefinition(ctx, slug, PipelineDefinitionWrite{
		Path: filePath, Content: content, Pre: pre, Commit: commit,
	})
	if err != nil {
		return RepoWriteResult{}, err
	}
	return RepoWriteResult{RepoPutResult: pw.RepoPutResult, Pipeline: &pw}, nil
}

// putOtherFile commits a file outside the pipelines repo; an agent's
// workflow file goes through WorkflowFiles first (agentcall.go).
func (s *BoxRepoService) putOtherFile(ctx context.Context, slug, repo, filePath, content string, commit func(context.Context) (RepoPutResult, error)) (RepoPutResult, error) {
	if !IsAgentCall(ctx) || !isWorkflowFilePath(repo, filePath) {
		return commit(ctx)
	}
	if s.WorkflowFiles == nil {
		return RepoPutResult{}, ErrBoxRepoUnavailable
	}
	return s.WorkflowFiles.GuardAgentWorkflowWrite(ctx, slug, filePath, content, commit)
}

// commitFile makes one file write's commit, telling the WriteObserver.
func (s *BoxRepoService) commitFile(ctx context.Context, client RepoFileClient, callerID core.UserID, repo, filePath, content, sha, message string) (res RepoPutResult, err error) {
	if s.WriteObserver != nil {
		if after := s.WriteObserver.BeforeRepoWrite(ctx, repo, filePath); after != nil {
			// Deferred so a panicking client still releases it; "" when the
			// commit failed.
			defer func() { after(res.SHA) }()
		}
	}
	author := resolveCommitAuthor(ctx, s.Users, callerID)
	if c, ok := client.(RepoFileCommitter); ok {
		res, err = c.PutContentsCommit(ctx, repo, filePath, content, sha, message, author)
	} else {
		res.SHA, err = client.PutContents(ctx, repo, filePath, content, sha, message, author)
	}
	if err != nil {
		res = RepoPutResult{}
		return RepoPutResult{}, err
	}
	return res, nil
}
