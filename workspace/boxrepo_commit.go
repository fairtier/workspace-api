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
	client, err := s.clientFor(ctx, callerID, repo)
	if err != nil {
		return RepoPutResult{}, err
	}
	if err := validateRepoPath(filePath); err != nil {
		return RepoPutResult{}, err
	}
	if message == "" {
		message = fmt.Sprintf("Update %s via FairTier Console", filePath)
	}
	var res RepoPutResult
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
