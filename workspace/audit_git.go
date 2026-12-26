package workspace

import (
	"context"
	"log/slog"
	"strings"
)

// Every commit workspace-api makes ends with the same trailer paragraph:
//
//	Update pipelines/orders.yaml
//
//	FairTier-Event: 01940f6e-8c2a-7c1e-9b1e-3f0a5d7c9e11
//	FairTier-Via: mcp, access token ftw_1a2b3c4d… (laptop)
//
// FairTier-Event is the audit event that made the commit (its id); it is the
// only key a program should read, and an event's trailer is genuine only if
// that event lists the commit (AuditService.GetAuditEvent with commit_sha).
// FairTier-Via is for a person reading git log: the client and the
// credential, never a secret. There is no actor line: who made the change is
// the event's, and a name written into git history stays there. THESE KEYS ARE
// PERMANENT: they are in customers' repositories and mirrors.
//
// One choke point: every RepoFileClient the mirrors and the box repo service
// use is wrapped here (auditRepoClient), so no commit leaves without it.

// Trailer keys.
const (
	AuditTrailerEvent = "FairTier-Event"
	AuditTrailerVia   = "FairTier-Via"
)

// RepoFileDeleteCommitter is implemented by a RepoFileClient that can report
// the commit a delete made (gitea.Client). Optional, like RepoFileCommitter.
type RepoFileDeleteCommitter interface {
	DeleteContentsCommit(ctx context.Context, repo, path, sha, message string, author *CommitAuthor) (string, error)
}

// Via is the actor as the FairTier-Via trailer names it: the client, then the
// credential when there is one to name.
func (a AuditActor) Via() string {
	client := a.Client
	if client == "" {
		client = AuditClientSystem
	}
	switch {
	case a.CredentialLabel != "":
		return client + ", " + a.CredentialLabel
	case a.Kind == AuditActorSystem && a.ID != "":
		return client + ", " + a.ID
	}
	return client
}

// trailerValue is one trailer line's value: one line, no control characters,
// at most 200 bytes.
func trailerValue(s string) string {
	return sanitizeAuditText(s, auditTextMax)
}

// WithAuditTrailer appends the trailer paragraph to a commit message. The
// message comes first, whatever it holds: git reads trailers from the last
// paragraph only, so nothing in it can add a line after ours.
func WithAuditTrailer(message, eventID, via string) string {
	msg := strings.TrimRight(defuseTrailers(strings.ReplaceAll(message, "\x00", "")), " \t\r\n")
	var b strings.Builder
	b.WriteString(msg)
	b.WriteString("\n\n")
	if eventID != "" {
		b.WriteString(AuditTrailerEvent + ": " + trailerValue(eventID) + "\n")
	}
	b.WriteString(AuditTrailerVia + ": " + trailerValue(via) + "\n")
	return b.String()
}

// defuseTrailers keeps a message from passing for a trailer: a line of its
// own that says FairTier-Event or FairTier-Via is indented, and so is a line
// starting "---", which git's trailer parser takes for the start of a patch
// (it would read the trailers before it instead of ours).
func defuseTrailers(message string) string {
	lines := strings.Split(message, "\n")
	for i, l := range lines {
		t := strings.TrimLeft(l, " \t")
		if strings.HasPrefix(l, "---") || strings.HasPrefix(t, AuditTrailerEvent+":") || strings.HasPrefix(t, AuditTrailerVia+":") {
			lines[i] = "  " + t
		}
	}
	return strings.Join(lines, "\n")
}

// ParseAuditTrailer reads the trailer of a commit message: the last
// paragraph's FairTier-Event and FairTier-Via. ok is false when the last
// paragraph is not a FairTier trailer.
func ParseAuditTrailer(message string) (eventID, via string, ok bool) {
	msg := strings.TrimRight(strings.ReplaceAll(message, "\r\n", "\n"), "\n ")
	last := msg
	if i := strings.LastIndex(msg, "\n\n"); i >= 0 {
		last = msg[i+2:]
	}
	for line := range strings.SplitSeq(last, "\n") {
		key, value, found := strings.Cut(line, ": ")
		if !found {
			return "", "", false
		}
		switch key {
		case AuditTrailerEvent:
			eventID = value
		case AuditTrailerVia:
			via = value
		default:
			return "", "", false
		}
	}
	return eventID, via, via != ""
}

// auditRepoClient wraps c so that every commit carries the trailer of the
// event it is made under, and the event learns the commit.
func auditRepoClient(c RepoFileClient, logger *slog.Logger) RepoFileClient {
	if c == nil {
		return nil
	}
	if _, ok := c.(*auditedRepoClient); ok {
		return c
	}
	return &auditedRepoClient{RepoFileClient: c, logger: logger}
}

type auditedRepoClient struct {
	RepoFileClient
	logger *slog.Logger
}

// commitTarget is the event one commit is attributed to.
type commitTarget struct {
	owner *AuditScope // the scope's own event
	child *AuditScope // an event of the commit's own
}

func (t commitTarget) eventID() string {
	if t.child != nil {
		return t.child.ID()
	}
	return t.owner.ID()
}

// via names the credential behind a commit: the request's, for its own
// file and for every other file its converge rewrites (the child event
// records that the workspace made that one); the component's, for a sweep.
func (t commitTarget) via() string {
	switch {
	case t.owner != nil && t.owner.event != nil:
		return t.owner.event.Actor.Via()
	case t.child != nil:
		return t.child.event.Actor.Via()
	}
	return "system, unattributed"
}

// target decides which event a commit of repo/path belongs to, beginning a
// child event when the scope does not own the file. A child that cannot be
// recorded refuses the commit.
func (c *auditedRepoClient) target(ctx context.Context, repo, path string) (commitTarget, error) {
	s := AuditScopeFromContext(ctx)
	if s == nil {
		if c.logger != nil {
			c.logger.WarnContext(ctx, "audit: a commit was made outside any audit event", "repo", repo, "path", path)
		}
		return commitTarget{}, nil
	}
	if s.owns(ctx, repo, path) {
		return commitTarget{owner: s}, nil
	}
	child, err := s.child(ctx, repo, path)
	if err != nil {
		return commitTarget{}, err
	}
	return commitTarget{owner: s, child: child}, nil
}

// done records the commit (or the failure to make it) on its event.
func (t commitTarget) done(ctx context.Context, f AuditFile, err error) {
	switch {
	case t.child != nil:
		if err == nil {
			t.child.addCommit(f)
			t.child.Finish(ctx, AuditOK, "", nil)
		} else {
			t.child.Finish(ctx, AuditFailed, "", nil)
		}
	case t.owner != nil && err == nil:
		t.owner.addCommit(f)
	}
}

func (c *auditedRepoClient) PutContents(ctx context.Context, repo, path, content, sha, message string, author *CommitAuthor) (string, error) {
	res, err := c.PutContentsCommit(ctx, repo, path, content, sha, message, author)
	return res.SHA, err
}

func (c *auditedRepoClient) PutContentsCommit(ctx context.Context, repo, path, content, sha, message string, author *CommitAuthor) (RepoPutResult, error) {
	t, err := c.target(ctx, repo, path)
	if err != nil {
		return RepoPutResult{}, err
	}
	msg := WithAuditTrailer(message, t.eventID(), t.via())
	var res RepoPutResult
	if cc, ok := c.RepoFileClient.(RepoFileCommitter); ok {
		res, err = cc.PutContentsCommit(ctx, repo, path, content, sha, msg, author)
	} else {
		res.SHA, err = c.RepoFileClient.PutContents(ctx, repo, path, content, sha, msg, author)
	}
	t.done(ctx, AuditFile{Repo: repo, Path: path, BlobBefore: sha, BlobAfter: res.SHA, Commit: res.CommitSHA}, err)
	return res, err
}

func (c *auditedRepoClient) DeleteContents(ctx context.Context, repo, path, sha, message string, author *CommitAuthor) error {
	t, err := c.target(ctx, repo, path)
	if err != nil {
		return err
	}
	msg := WithAuditTrailer(message, t.eventID(), t.via())
	var commit string
	if dc, ok := c.RepoFileClient.(RepoFileDeleteCommitter); ok {
		commit, err = dc.DeleteContentsCommit(ctx, repo, path, sha, msg, author)
	} else {
		err = c.RepoFileClient.DeleteContents(ctx, repo, path, sha, msg, author)
	}
	t.done(ctx, AuditFile{Repo: repo, Path: path, BlobBefore: sha, Commit: commit, Deleted: true}, err)
	return err
}

// errNoBranches is a proposal asked of a client that cannot work on
// branches.
var errNoBranches = ErrBoxRepoUnavailable

func (c *auditedRepoClient) branches() (RepoBranchClient, error) {
	bc, ok := c.RepoFileClient.(RepoBranchClient)
	if !ok {
		return nil, errNoBranches
	}
	return bc, nil
}

func (c *auditedRepoClient) ListTreeAt(ctx context.Context, repo, ref string) ([]RepoFileEntry, error) {
	bc, err := c.branches()
	if err != nil {
		return nil, err
	}
	return bc.ListTreeAt(ctx, repo, ref)
}

func (c *auditedRepoClient) BranchExists(ctx context.Context, repo, branch string) (bool, error) {
	bc, err := c.branches()
	if err != nil {
		return false, err
	}
	return bc.BranchExists(ctx, repo, branch)
}

// PutContentsOnBranch is PutContentsCommit's audit on a branch: the commit
// carries the trailer, and the event records the branch with the file.
func (c *auditedRepoClient) PutContentsOnBranch(ctx context.Context, repo, path, content, sha, message string, author *CommitAuthor, branch string, newBranch bool) (RepoPutResult, error) {
	bc, err := c.branches()
	if err != nil {
		return RepoPutResult{}, err
	}
	t, err := c.target(ctx, repo, path)
	if err != nil {
		return RepoPutResult{}, err
	}
	msg := WithAuditTrailer(message, t.eventID(), t.via())
	res, err := bc.PutContentsOnBranch(ctx, repo, path, content, sha, msg, author, branch, newBranch)
	t.done(ctx, AuditFile{Repo: repo, Path: path, Branch: branch, BlobBefore: sha, BlobAfter: res.SHA, Commit: res.CommitSHA}, err)
	return res, err
}

func (c *auditedRepoClient) PullRequestFor(ctx context.Context, repo, branch string) (*PullRequest, error) {
	bc, err := c.branches()
	if err != nil {
		return nil, err
	}
	return bc.PullRequestFor(ctx, repo, branch)
}

func (c *auditedRepoClient) OpenPullRequest(ctx context.Context, repo, branch, title, body string) (*PullRequest, error) {
	bc, err := c.branches()
	if err != nil {
		return nil, err
	}
	return bc.OpenPullRequest(ctx, repo, branch, title, body)
}
