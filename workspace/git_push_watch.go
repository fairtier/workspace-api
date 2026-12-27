package workspace

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/otel/metric"
)

// A repository admin can change the secret of the workspace's push webhook
// in Gitea (its settings page can; the workspace cannot read it back). Every
// delivery is then refused, and the pushes would be filled in from the
// activity feed alone, unverified where the feed hides the account. The
// watch makes that visible and repairs it: every refusal is counted in the
// deliveries metric, a run of them (gitPushRefusalsToReplace in a row, with
// no signed delivery between) is a push_webhook.signature_refused system
// event at most once an hour per repository, and wakes the GitPushWebhooks
// loop, which replaces that repository's hook with a new secret, at most
// once an hour per repository.
//
// It is memory, not the database: an unsigned request writes nothing, and
// a restart only starts the count again. Anyone who can reach the route can
// send refusals; what they get is a rate-limited event and a hook made anew.

const (
	// gitPushRefusalsToReplace is how many refusals in a row replace a hook.
	gitPushRefusalsToReplace = 5
	// gitPushRefusalEvery bounds the audit event and the replacement, each
	// per repository.
	gitPushRefusalEvery = time.Hour
)

// GitPushSignatureWatch counts the deliveries refused for their signature,
// per repository. The zero value is not usable; a nil one does nothing.
type GitPushSignatureWatch struct {
	Slug    string
	Auditor *Auditor
	// Now is a seam for tests; nil uses time.Now.
	Now func() time.Time

	mu    sync.Mutex
	repos map[string]*gitPushRefusals
	wake  chan struct{}
}

type gitPushRefusals struct {
	inARow    int
	lastEvent time.Time
	// lastWake is when a replacement was last asked for; pending until the
	// loop has made the hook anew. Asked at most once an hour, whether or
	// not the loop could act on it (a repository it skips, Gitea down), so
	// a sender's rate never sets the loop's.
	lastWake time.Time
	pending  bool
}

// NewGitPushSignatureWatch returns an empty watch for slug.
func NewGitPushSignatureWatch(slug string, auditor *Auditor) *GitPushSignatureWatch {
	return &GitPushSignatureWatch{Slug: slug, Auditor: auditor, repos: map[string]*gitPushRefusals{}, wake: make(chan struct{}, 1)}
}

// Wake is signalled when a repository's hook is due for replacement.
func (w *GitPushSignatureWatch) Wake() <-chan struct{} {
	if w == nil {
		return nil
	}
	return w.wake
}

func (w *GitPushSignatureWatch) now() time.Time {
	if w.Now != nil {
		return w.Now()
	}
	return time.Now()
}

func (w *GitPushSignatureWatch) state(repo string) *gitPushRefusals {
	s, ok := w.repos[repo]
	if !ok {
		s = &gitPushRefusals{}
		w.repos[repo] = s
	}
	return s
}

// refused counts one delivery to repo whose signature did not match.
func (w *GitPushSignatureWatch) refused(ctx context.Context, repo string) {
	if w == nil {
		return
	}
	w.mu.Lock()
	s := w.state(repo)
	s.inARow++
	now := w.now()
	event := s.inARow >= gitPushRefusalsToReplace && now.Sub(s.lastEvent) >= gitPushRefusalEvery
	if event {
		s.lastEvent = now
	}
	wake := s.inARow >= gitPushRefusalsToReplace && now.Sub(s.lastWake) >= gitPushRefusalEvery
	if wake {
		s.lastWake, s.pending = now, true
	}
	w.mu.Unlock()
	if event {
		w.Auditor.Record(ctx, &AuditEvent{
			CustomerSlug: w.Slug, Category: AuditSystem, Action: "push_webhook.signature_refused", Procedure: "system",
			Outcome:      AuditDenied,
			Actor:        AuditActor{Kind: AuditActorSystem, ID: "workspace", CredentialKind: AuditCredNone, Client: AuditClientSystem},
			ResourceKind: "push_webhook", ResourceName: repo,
		})
	}
	if wake {
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
}

// signed ends repo's run of refusals.
func (w *GitPushSignatureWatch) signed(repo string) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if s, ok := w.repos[repo]; ok {
		s.inARow = 0
	}
}

// due reports whether repo's hook is to be replaced.
func (w *GitPushSignatureWatch) due(repo string) bool {
	if w == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	s, ok := w.repos[repo]
	return ok && s.pending
}

// replaced records that repo's hook was made anew: its count starts again.
func (w *GitPushSignatureWatch) replaced(ctx context.Context, repo string) {
	if w == nil {
		return
	}
	gitPushHookReplacements.Add(ctx, 1, metric.WithAttributes(attrGitRepo.String(repo)))
	w.mu.Lock()
	defer w.mu.Unlock()
	s := w.state(repo)
	s.inARow, s.pending = 0, false
}
