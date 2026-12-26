package workspace

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/fairtier/workspace-api/core"
)

// A proposal is a change to a box repo that nothing runs until a person
// merges it: its commits go to the branch proposal/<name>, never the default
// branch, and a pull request from that branch into the default branch is
// opened in the workspace's own Gitea, where a person reviews the diff and
// merges it (docs/mcp.md § "Code an agent writes is a proposal").
//
// It is how an agent changes code that an engine runs: the dbt project in
// the transformations repo and the Rill project. Both run SQL in DuckDB with
// HTTPS reach (a model, a macro, a dbt package, a Rill source or even a
// metrics view's measure can read_csv('https://…')), so no check of a file's
// content can tell a read of the lakehouse from a read of the internet, and
// neither project has an off switch the way pipelines and workflows have
// enabled. A branch is the off switch git already has: the worker runs a
// transformation's repo_ref (main), and both Rill instances fast-forward the
// default branch only. A person's merge is the "person enables" of the
// agent rule (agentcall.go).

// proposalBranchPrefix is the branch namespace of proposals.
const proposalBranchPrefix = "proposal/"

// ProposalBranch is the branch of the proposal named name.
func ProposalBranch(name string) string { return proposalBranchPrefix + name }

// PullRequest is a proposal's pull request in the box's Gitea.
type PullRequest struct {
	Number int64
	// URL is the pull request's page in the workspace's git server.
	URL string
	// Open is false once it is merged or closed.
	Open bool
}

// RepoBranchClient is implemented by a RepoFileClient that can work on
// branches other than the default one and open pull requests (gitea.Client).
// Optional, like RepoFileCommitter: without it proposals are unavailable.
type RepoBranchClient interface {
	// ListTreeAt is ListTree on the branch ref.
	ListTreeAt(ctx context.Context, repo, ref string) ([]RepoFileEntry, error)
	// BranchExists reports whether the branch is in the repo.
	BranchExists(ctx context.Context, repo, branch string) (bool, error)
	// PutContentsOnBranch is PutContentsCommit on branch; newBranch creates
	// the branch from the default branch first (sha then guards the file as
	// it is on the default branch).
	PutContentsOnBranch(ctx context.Context, repo, path, content, sha, message string, author *CommitAuthor, branch string, newBranch bool) (RepoPutResult, error)
	// PullRequestFor is the newest pull request from branch into the
	// default branch, in any state; nil when there is none.
	PullRequestFor(ctx context.Context, repo, branch string) (*PullRequest, error)
	// OpenPullRequest opens a pull request from branch into the default
	// branch.
	OpenPullRequest(ctx context.Context, repo, branch, title, body string) (*PullRequest, error)
}

// ErrProposalClosed is a write to a proposal whose pull request was merged
// or closed: its branch is history, so the change needs a new proposal.
type ErrProposalClosed struct {
	Name   string
	Number int64
}

func (e *ErrProposalClosed) Error() string {
	return fmt.Sprintf("proposal %q is merged or closed (pull request #%d); write the change to a new proposal", e.Name, e.Number)
}

// ProposalWriteResult is what ProposeFile made.
type ProposalWriteResult struct {
	RepoPutResult
	Branch string
	// PullRequest is nil when opening it failed after the commit; the next
	// write to the proposal opens it.
	PullRequest *PullRequest
}

// msgAgentWritesProposal refuses an agent's direct write of code an engine
// runs (isProposalOnlyPath).
const msgAgentWritesProposal = "an agent's change to %s is a proposal: write it with a proposal name (it goes to the branch proposal/<name> and a pull request), and a person merges it; nothing runs it until then"

// isProposalOnlyPath is a file an agent may change only through a proposal:
// every file of the Rill project, and every file of the transformations repo
// but the workspace's own definition files (transformations/*.yaml,
// workflows/*.yaml), which are held to the agent rule by their enabled key
// instead (agentcall.go). It names the project for the refusal.
func isProposalOnlyPath(repo, p string) (string, bool) {
	switch repo {
	case "rill":
		return "the Rill project", true
	case transformationsRepo:
		if isWorkflowFilePath(repo, p) || isTransformationFilePath(repo, p) {
			return "", false
		}
		return "the dbt project", true
	}
	return "", false
}

// refuseAgentDirectWrite refuses an agent's write to the default branch of
// a file only a proposal may change.
func refuseAgentDirectWrite(ctx context.Context, repo, p string) error {
	if !IsAgentCall(ctx) {
		return nil
	}
	if what, ok := isProposalOnlyPath(repo, p); ok {
		return &ErrAgentMayNotStart{Msg: fmt.Sprintf(msgAgentWritesProposal, what)}
	}
	return nil
}

// validateProposal checks a proposal's repo and name.
func validateProposal(repo, name string) error {
	if repo != "rill" && repo != transformationsRepo {
		return &ErrInvalidSourceConfig{Field: "proposal", Msg: "proposals are made in the rill and transformations repositories; a pipeline's file is checked and taken in when it is written"}
	}
	if !ValidResourceName(name) {
		return &ErrInvalidSourceConfig{Field: "proposal", Msg: fmt.Sprintf("%q is not a valid proposal name: use 1 to 63 lowercase letters, digits and '-', starting and ending with a letter or digit", name)}
	}
	return nil
}

// branchClient is the RepoBranchClient behind client.
func branchClient(client RepoFileClient) (RepoBranchClient, error) {
	bc, ok := client.(RepoBranchClient)
	if !ok {
		return nil, ErrBoxRepoUnavailable
	}
	return bc, nil
}

// ProposeFile creates or updates one file on the proposal's branch, creating
// the branch from the default branch on its first write, and opens the
// proposal's pull request when it has none. A merged or closed proposal is
// refused (ErrProposalClosed). Nothing is checked against the workspace's
// state: nothing runs a branch, and the merge is a person's push, which the
// adopt passes take in as any push.
func (s *BoxRepoService) ProposeFile(ctx context.Context, callerID core.UserID, repo, proposal, filePath, content, sha, message string) (ProposalWriteResult, error) {
	bc, err := s.proposalClient(ctx, callerID, repo, proposal)
	if err != nil {
		return ProposalWriteResult{}, err
	}
	if err := validateRepoPath(filePath); err != nil {
		return ProposalWriteResult{}, err
	}
	if message == "" {
		message = fmt.Sprintf("Update %s", filePath)
	}
	branch := ProposalBranch(proposal)

	// One proposal write at a time: two first writes would both try to
	// create the branch, and both open its pull request.
	s.proposalWrites.Lock()
	defer s.proposalWrites.Unlock()

	pr, exists, err := proposalState(ctx, bc, repo, proposal)
	if err != nil {
		return ProposalWriteResult{}, err
	}
	author := resolveCommitAuthor(ctx, s.Users, callerID)
	put, err := bc.PutContentsOnBranch(ctx, repo, filePath, content, sha, message, author, branch, !exists)
	if err != nil {
		return ProposalWriteResult{}, err
	}
	res := ProposalWriteResult{RepoPutResult: put, Branch: branch, PullRequest: pr}
	if pr == nil {
		res.PullRequest, err = s.openProposal(ctx, bc, repo, proposal, branch, message)
		if err != nil && s.Logger != nil {
			s.Logger.WarnContext(ctx, "open a proposal's pull request", "repo", repo, "branch", branch, "err", err)
		}
	}
	return res, nil
}

// proposalClient is the branch client of repo for the proposal, both
// checked.
func (s *BoxRepoService) proposalClient(ctx context.Context, callerID core.UserID, repo, proposal string) (RepoBranchClient, error) {
	client, _, err := s.clientFor(ctx, callerID, repo)
	if err != nil {
		return nil, err
	}
	if err := validateProposal(repo, proposal); err != nil {
		return nil, err
	}
	return branchClient(client)
}

// proposalState is the proposal's open pull request (nil when it has none
// yet) and whether its branch exists; a merged or closed one is
// ErrProposalClosed.
func proposalState(ctx context.Context, bc RepoBranchClient, repo, proposal string) (*PullRequest, bool, error) {
	branch := ProposalBranch(proposal)
	pr, err := bc.PullRequestFor(ctx, repo, branch)
	if err != nil {
		return nil, false, fmt.Errorf("find the pull request of %s: %w", branch, err)
	}
	if pr != nil && !pr.Open {
		return nil, false, &ErrProposalClosed{Name: proposal, Number: pr.Number}
	}
	exists, err := bc.BranchExists(ctx, repo, branch)
	if err != nil {
		return nil, false, fmt.Errorf("find branch %s: %w", branch, err)
	}
	return pr, exists, nil
}

// openProposal opens the proposal's pull request; when one appeared
// meanwhile (Gitea answers a duplicate with a conflict), that one is it.
func (s *BoxRepoService) openProposal(ctx context.Context, bc RepoBranchClient, repo, proposal, branch, firstMessage string) (*PullRequest, error) {
	title := "Proposal " + proposal + ": " + firstLine(firstMessage)
	body := "Proposed through the workspace's MCP endpoint or API. Nothing runs this branch: " +
		"the worker and Rill run the default branch, so the change takes effect when a person merges it.\n\n" +
		"Each commit names the audit event and the credential that made it (FairTier-Event, FairTier-Via)."
	pr, err := bc.OpenPullRequest(ctx, repo, branch, title, body)
	if errors.Is(err, ErrRepoFileChanged) {
		return bc.PullRequestFor(ctx, repo, branch)
	}
	return pr, err
}

// firstLine is a commit message's summary line, bounded for a title.
func firstLine(s string) string {
	s, _, _ = strings.Cut(strings.TrimSpace(s), "\n")
	if len(s) > 120 {
		s = s[:120]
	}
	return s
}

// ListProposalFiles is ListFiles on the proposal's branch.
func (s *BoxRepoService) ListProposalFiles(ctx context.Context, callerID core.UserID, repo, proposal string) ([]RepoFileEntry, error) {
	bc, err := s.proposalClient(ctx, callerID, repo, proposal)
	if err != nil {
		return nil, err
	}
	entries, err := bc.ListTreeAt(ctx, repo, ProposalBranch(proposal))
	if err != nil {
		return nil, fmt.Errorf("list %s tree of proposal %s: %w", repo, proposal, err)
	}
	visible := entries[:0]
	for _, e := range entries {
		if !isHiddenRepoPath(e.Path) {
			visible = append(visible, e)
		}
	}
	return visible, nil
}

// GetProposalFile is GetFile on the proposal's branch.
func (s *BoxRepoService) GetProposalFile(ctx context.Context, callerID core.UserID, repo, proposal, filePath string) (RepoFile, error) {
	client, _, err := s.clientFor(ctx, callerID, repo)
	if err != nil {
		return RepoFile{}, err
	}
	if err := validateProposal(repo, proposal); err != nil {
		return RepoFile{}, err
	}
	if err := validateRepoRead(repo, filePath); err != nil {
		return RepoFile{}, err
	}
	content, sha, err := client.GetContentsAt(ctx, repo, filePath, ProposalBranch(proposal))
	if err != nil {
		return RepoFile{}, err
	}
	return RepoFile{Content: content, SHA: sha}, nil
}
