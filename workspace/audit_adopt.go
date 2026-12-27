package workspace

import (
	"context"
	"strings"
)

// What git changed, as the workspace takes it in, is recorded too: a
// definition file edited, added, moved or removed by a push and adopted into
// the database is a "system" event with git as its actor, listing the
// commits git made to the file since the workspace's last render. The
// commit's author is recorded as claimed_author: what the commit says, which
// anyone with push access can write. Beside it, pusher is the account the
// box's Gitea says pushed the newest of them to the default branch
// (git_push.go), when that signed delivery is stored by then; otherwise the
// trail's readers fill it in from the records as they stand
// (FillGitPushers).
//
// An adoption is recorded in two phases like any change: the row is begun
// before the database is written, and a failure to begin fails the pass, so
// the render row stays unstamped and the next sweep tries again. A refusal
// or a held deletion changes nothing and is written once, when it is first
// reported (each site already reports once per commit or per set of files).
//
// The events take the audit scope the pass runs under: a sweep's (no
// parent) or a save's (the save's event is the parent). Without a scope
// nothing is recorded.

// gitCommitWalk is how many of a file's commits an event lists at most.
const gitCommitWalk = 20

// Adoption actions.
const (
	gitAdopt         = "git.adopt"
	gitImport        = "git.import"
	gitRestore       = "git.restore"
	gitMove          = "git.move"
	gitDelete        = "git.delete"
	gitCredentials   = "git.credentials_external"
	gitRefused       = "git.refused"
	gitImportRefused = "git.import_refused"
	gitDeleteHeld    = "git.delete_held"
)

// gitActor is git: who pushed is not known, only what the commits claim.
var gitActor = AuditActor{
	Kind: AuditActorGit, ID: "git", Label: "git push",
	CredentialKind: AuditCredGitPush, Client: AuditClientGit,
}

// gitEvent is the event of one file git changed. uid is the resource's id
// when the workspace knows it ("" for a file not yet imported).
func gitEvent(ctx context.Context, client RepoFileClient, slug, action, repo, path, uid, blob string) (*Auditor, *AuditEvent) {
	scope := AuditScopeFromContext(ctx)
	if scope == nil || scope.auditor == nil || scope.auditor.Log == nil {
		return nil, nil
	}
	a := scope.auditor
	if slug == "" {
		slug = auditSlugFromContext(ctx)
	}
	if slug == "" && scope.event != nil {
		slug = scope.event.CustomerSlug
	}
	ev := &AuditEvent{
		CustomerSlug: slug, ParentID: scope.ID(), Category: AuditSystem, Action: action,
		Procedure: "adopt", Actor: gitActor, ResourceUID: uid,
		Detail: AuditDetail{Files: []AuditFile{{Repo: repo, Path: path, BlobAfter: blob, Deleted: action == gitDelete}}},
	}
	ev.ResourceKind, ev.ResourceName = AuditResourceForPath(repo, path)
	if client != nil {
		a.foreignCommits(ctx, client, slug, repo, path, ev)
	}
	return a, ev
}

// beginGitChange begins the event of an adoption about to be written. A nil
// scope with a nil error: nothing is recorded. An error: the adoption must
// not be written.
func beginGitChange(ctx context.Context, client RepoFileClient, slug, action, repo, path, uid, blob string) (*AuditScope, error) {
	a, ev := gitEvent(ctx, client, slug, action, repo, path, uid, blob)
	if a == nil {
		return nil, nil
	}
	_, s, err := a.Begin(ctx, ev)
	return s, err
}

// finishGitChange completes it: ok, or failed with no reason recorded (the
// pass's error is the database's or git's, never the event's to keep).
func finishGitChange(ctx context.Context, s *AuditScope, uid string, err error) {
	if s == nil {
		return
	}
	outcome := AuditOK
	if err != nil {
		outcome = AuditFailed
	}
	s.Finish(ctx, outcome, "", func(c *AuditCompletion) {
		if uid != "" {
			c.ResourceUID = uid
		}
	})
}

// beginSystemChange begins the event of a change the workspace makes on its
// own to a resource's row (not a file): the actor is the scope's component,
// or the workspace when the work runs under a request.
// It returns the event's context: a commit made under it (the converge that
// writes the change to the repo) is listed on the event when it is the
// resource's own file, and is a child event of it otherwise.
func beginSystemChange(ctx context.Context, slug, action, kind, name, uid string) (context.Context, *AuditScope, error) {
	scope := AuditScopeFromContext(ctx)
	if scope == nil || scope.auditor == nil || scope.auditor.Log == nil {
		return ctx, nil, nil
	}
	actor := scope.childActor
	if actor.Kind == "" {
		actor = AuditActor{Kind: AuditActorSystem, ID: "workspace", CredentialKind: AuditCredNone, Client: AuditClientSystem}
	}
	return scope.auditor.Begin(ctx, &AuditEvent{
		CustomerSlug: slug, ParentID: scope.ID(), Category: AuditSystem, Action: action, Procedure: "system",
		Actor: actor, ResourceKind: kind, ResourceName: name, ResourceUID: uid,
	})
}

// recordGitRefusal writes the event of a git change the workspace did not
// take in. code is a Connect code name, never the reason's text: the reason
// quotes the file.
func recordGitRefusal(ctx context.Context, client RepoFileClient, slug, action, repo, path, uid, blob, code string) {
	a, ev := gitEvent(ctx, client, slug, action, repo, path, uid, blob)
	if a == nil {
		return
	}
	ev.Outcome, ev.ErrorCode = AuditInvalid, code
	a.Record(ctx, ev)
}

// foreignCommits sets on ev the commits git made to path since the last one
// an event of the workspace already lists (the workspace's own render, or an
// earlier adoption): newest first, at most gitCommitWalk, with the newest
// one's claimed author and, when known, its pusher. Best-effort: a failure
// lists nothing.
func (a *Auditor) foreignCommits(ctx context.Context, client RepoFileClient, slug, repo, path string, ev *AuditEvent) {
	shas, author, total, truncated := a.listForeignCommits(ctx, client, slug, repo, path)
	ev.Commits, ev.Detail.ClaimedAuthor, ev.Detail.CommitsTotal, ev.Detail.CommitsTruncated = shas, author, total, truncated
	if len(shas) == 0 || a.Pushers == nil {
		return
	}
	ref := GitCommitRef{Repo: repo, SHA: shas[0]}
	pushers, err := a.Pushers.GitPushers(ctx, slug, []GitCommitRef{ref})
	if err != nil {
		return
	}
	// Only a final record is kept in the event: a delivery to the default
	// branch still missing (late, or lost and filled in at the next one)
	// would replace any other, and the readers fill that in as it stands.
	if p, ok := pushers[ref]; ok && p.Final {
		ev.Detail.Pusher, ev.Detail.PusherSource = p.Login, p.Source
	}
}

func (a *Auditor) listForeignCommits(ctx context.Context, client RepoFileClient, slug, repo, path string) (shas []string, author string, total int, truncated bool) {
	commits, err := client.ListCommits(ctx, repo, path, gitCommitWalk+1)
	if err != nil || len(commits) == 0 {
		return nil, "", 0, false
	}
	all := make([]string, 0, len(commits))
	for _, c := range commits {
		all = append(all, c.SHA)
	}
	known, err := a.Log.KnownAuditCommits(ctx, slug, all)
	if err != nil {
		known = nil
	}
	for _, c := range commits {
		if known[c.SHA] {
			return shas, author, total, false
		}
		if len(shas) == gitCommitWalk {
			return shas, author, total, true
		}
		if author == "" {
			author = claimedAuthor(c)
		}
		shas = append(shas, c.SHA)
		total++
	}
	return shas, author, total, false
}

func claimedAuthor(c RepoCommit) string {
	switch {
	case c.AuthorName != "" && c.AuthorEmail != "":
		return c.AuthorName + " <" + c.AuthorEmail + ">"
	case c.AuthorEmail != "":
		return "<" + c.AuthorEmail + ">"
	}
	return strings.TrimSpace(c.AuthorName)
}
