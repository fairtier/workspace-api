package workspace

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/metric"
)

// Who pushed (README § "The audit trail", "Git edits"). A commit's author is
// what the commit says; the account that pushed it is what the box's Gitea
// knows. Each repository the workspace reads (rill, transformations,
// pipelines) carries a push webhook the workspace ensures itself
// (git_push_webhook.go), signed with a secret generated here and kept only in
// this database. Every delivery is stored as git_pushes rows, one per commit
// the push brought to its ref, with the pusher Gitea names. The range is
// listed through the commits API (after, not reachable from before), never
// taken from the payload's commits, which Gitea cuts to
// [ui] FEED_MAX_COMMIT_NUM (5 by default).
//
// Gitea does not retry a failed delivery. A delivery whose before is not the
// last after stored for its ref shows the pushes in between were missed;
// their commits are listed too and attributed from the repository's activity
// feed, which hides a user who keeps their activity private: such a commit is
// stored with no pusher (source "feed"), unverified.

// Where a pusher record comes from.
const (
	// GitPushFromWebhook: a signed delivery of the push itself.
	GitPushFromWebhook = "webhook"
	// GitPushFromFeed: a missed delivery, filled from the activity feed.
	// With no pusher, the feed did not name one: unverified.
	GitPushFromFeed = "feed"
)

// gitPushRepos are the repositories that carry the push webhook: the ones
// whose edits the workspace takes in or serves (rill only while it is
// enabled).
var gitPushRepos = []string{transformationsRepo, pipelinesRepo, rillRepo}

// Bounds of one delivery's work.
const (
	// gitPushWalkMax is how many commits one push (or one gap) lists at
	// most; past it the rest of the range is not recorded.
	gitPushWalkMax = 1000
	// gitPushPage is the page size asked of the commits API and the feed
	// (Gitea answers at most its MAX_RESPONSE_ITEMS, 50 by default).
	gitPushPage = 50
	// gitPushFeedPages is how far back the activity feed is read for a gap.
	gitPushFeedPages = 10
)

// GitPush is one row of git_pushes: a commit a push brought to a ref, or
// the push alone (SHA "") when it brought none (a branch moved back, a
// deletion, a test delivery), which still records the ref's new after.
type GitPush struct {
	Repo   string
	Ref    string
	Before string
	After  string
	SHA    string
	// DefaultBranch: Ref is the repository's default branch, whose pusher
	// is the one an adoption names.
	DefaultBranch bool
	// PusherID and PusherLogin are the Gitea account that pushed; 0 and ""
	// when not known (a feed entry hidden from the workspace's user).
	PusherID    int64
	PusherLogin string
	// Source is GitPushFromWebhook or GitPushFromFeed.
	Source string
	// Delivery is the X-Gitea-Delivery id ("" for a gap's rows).
	Delivery   string
	ReceivedAt time.Time
}

// GitPushEvent is one push the workspace took in (git_push_events): a
// signed delivery, or a push a gap filled in from the activity feed. Unlike
// the rows, which keep one per commit and range, a push repeated after it
// was undone (A→B, B→A, A→B) is an event of its own, so every push is
// attributable. A commit's pushes are the events whose range has a row of
// the commit.
type GitPushEvent struct {
	Repo          string
	Ref           string
	Before        string
	After         string
	DefaultBranch bool
	// PusherID and PusherLogin are 0 and "" when not known.
	PusherID    int64
	PusherLogin string
	Source      string
	// Delivery is the X-Gitea-Delivery id ("" for a feed event).
	Delivery   string
	ReceivedAt time.Time
}

// GitPushRecord is one push of a commit, as the trail's readers list it.
type GitPushRecord struct {
	// Login is "" when the record does not name the account.
	Login      string
	Source     string
	Ref        string
	ReceivedAt time.Time
}

// GitPushesListed is how many pushes of one commit the readers list at most:
// the newest.
const GitPushesListed = 20

// GitPusher is who pushed one commit, as the record says.
type GitPusher struct {
	// Login is "" when the record does not name the account.
	Login  string
	Source string
	// Final: a signed delivery of the push to the default branch, which no
	// later record replaces.
	Final bool
	// Pushes are every push of the commit (git_push_events), oldest first:
	// at most GitPushesListed, the newest, and PushesTruncated when there
	// were more.
	Pushes          []GitPushRecord
	PushesTruncated bool
}

// GitCommitRef names one commit of one repository.
type GitCommitRef struct {
	Repo string
	SHA  string
}

// GitPushWebhook is the workspace's record of a repository's push webhook:
// the Gitea hook it made, the address it delivers to and the secret it signs
// with (encrypted at rest). Gitea never shows a hook's secret again, so a
// hook the record does not name is replaced rather than trusted.
type GitPushWebhook struct {
	Repo   string
	HookID int64
	URL    string
	Secret string
}

// GitPushHead is the last push the workspace took in for a ref: what the
// next delivery's before is compared with. Bookkeeping beside the rows
// (git_push_heads), never pruned: a repeated push (A→B, B→A, A→B) brings no
// row the first did not, and a replayed old delivery must not move it.
type GitPushHead struct {
	Repo     string
	Ref      string
	Before   string
	After    string
	Delivery string
	// PusherID is the account that pushed it (0: not recorded): the same
	// range again by another account is no redelivery.
	PusherID int64
}

// GitPushStore keeps the pusher records and the webhooks' secrets.
// postgres.Repository implements it.
type GitPushStore interface {
	// GitPushHead is the last push taken in for repo's ref; ok false when
	// none is.
	GitPushHead(ctx context.Context, customerSlug, repo, ref string) (head GitPushHead, ok bool, err error)
	// KnownGitPushCommits returns which of shas a stored push of repo
	// brought, on any ref.
	KnownGitPushCommits(ctx context.Context, customerSlug, repo string, shas []string) (map[string]bool, error)
	// RecordGitPushes stores the rows and the events, and sets the ref's
	// head (a head with Ref "" leaves it), in one transaction; a row
	// already stored is kept as it is, except that a signed row replaces a
	// feed row of the same push. Every event is added.
	RecordGitPushes(ctx context.Context, customerSlug string, rows []GitPush, events []GitPushEvent, head GitPushHead) error
	// UpgradeGitPushes replaces, with the signed rows, the feed rows of the
	// same push that name no account or the same one, and adds none: a
	// delivery older than the ref's head. The event is added unless the
	// same account's signed event of its range is already read (a replay)
	// or no row of its range is stored (pruned, or a gap filled in over a
	// wider range); it
	// supersedes the newest feed event of its range that names no account
	// or the same one.
	UpgradeGitPushes(ctx context.Context, customerSlug string, rows []GitPush, event GitPushEvent) error
	GitPusherReader
	// GetGitPushWebhook returns repo's webhook record, nil when none.
	GetGitPushWebhook(ctx context.Context, customerSlug, repo string) (*GitPushWebhook, error)
	// SetGitPushWebhook stores or replaces repo's webhook record.
	SetGitPushWebhook(ctx context.Context, customerSlug string, w GitPushWebhook) error
}

// GitPusherReader says who pushed commits.
type GitPusherReader interface {
	// GitPushers returns, for each commit with a record, who pushed it:
	// its push to the default branch first, the earliest such push; and
	// every push of it, oldest first.
	GitPushers(ctx context.Context, customerSlug string, commits []GitCommitRef) (map[GitCommitRef]GitPusher, error)
}

// RepoActivity is one entry of a repository's activity feed, reduced to a
// push: the account (when the feed shows it), the ref, the range when the
// entry carries one, and the commits it lists (the head first; cut like
// the webhook's).
type RepoActivity struct {
	OpType     string
	RefName    string
	ActorID    int64
	ActorLogin string
	Before     string
	After      string
	Commits    []string
}

// RepoPushHistoryClient is the read side of a repository's pushes in the
// box's Gitea.
type RepoPushHistoryClient interface {
	// ListCommitRange lists one page (from 1) of the commits reachable from
	// head and not from base, newest first; base "" walks head's whole
	// history. more reports whether a further page follows.
	ListCommitRange(ctx context.Context, repo, head, base string, page, limit int) (shas []string, more bool, err error)
	// ListRepoActivity reads one page (from 1) of the repository's
	// activity feed, newest first.
	ListRepoActivity(ctx context.Context, repo string, page, limit int) ([]RepoActivity, error)
	// BranchExists reports whether repo has the branch.
	BranchExists(ctx context.Context, repo, branch string) (bool, error)
	// CommitExists reports whether repo has the commit; false, not an
	// error, when Gitea answers that it does not.
	CommitExists(ctx context.Context, repo, sha string) (bool, error)
}

// Delivery errors the handler answers by.
var (
	// ErrGitPushUnauthenticated: no webhook of the workspace's signed it.
	ErrGitPushUnauthenticated = errors.New("the delivery is not signed by a push webhook of this workspace")
	// ErrGitPushInvalid: the payload is not a push the workspace reads.
	ErrGitPushInvalid = errors.New("the delivery is not a push to a workspace repository")
)

// GitPushDelivery is one webhook request as it arrived.
type GitPushDelivery struct {
	// Repo is the repository the hook's address names
	// (POST /webhooks/gitea/push/{repo}): it picks the secret, so nothing
	// of the body is read before the signature is checked.
	Repo string
	// ID is X-Gitea-Delivery.
	ID string
	// Signature is X-Gitea-Signature: hex HMAC-SHA256 of Body.
	Signature string
	Body      []byte
}

// pushPayload is the part of Gitea's push payload that is read.
type pushPayload struct {
	Ref    string `json:"ref"`
	Before string `json:"before"`
	After  string `json:"after"`
	Pusher struct {
		ID    int64  `json:"id"`
		Login string `json:"login"`
	} `json:"pusher"`
	Repository struct {
		Name          string `json:"name"`
		DefaultBranch string `json:"default_branch"`
		Owner         struct {
			Login string `json:"login"`
		} `json:"owner"`
	} `json:"repository"`
}

// GitPushReceiver stores the pushes the webhooks deliver.
type GitPushReceiver struct {
	Workspaces  Resolver
	Credentials BoxGitCredentialStore
	// NewClient builds the box Gitea client the ranges are listed with
	// (gitea.Client).
	NewClient func(baseURL, username, token string) RepoPushHistoryClient
	Store     GitPushStore
	// Owner is the account every repository of the box lives under
	// (gitea.Owner); a delivery for another owner's repository is refused.
	Owner  string
	Slug   string
	Logger *slog.Logger
	// Watch, optional, counts the deliveries refused for their signature
	// (git_push_watch.go), shared with the GitPushWebhooks that replaces a
	// hook that keeps failing.
	Watch *GitPushSignatureWatch
	now   func() time.Time

	// mu makes deliveries one at a time: each compares its before with
	// the last after stored.
	mu sync.Mutex
}

// Receive checks a delivery's signature and stores the push it reports.
// ErrGitPushUnauthenticated and ErrGitPushInvalid are the sender's; any
// other error is the workspace's (the push is not stored, and the next
// delivery to the ref fills it in as a gap).
func (r *GitPushReceiver) Receive(ctx context.Context, d GitPushDelivery) error {
	outcome, err := r.receive(ctx, d)
	if err != nil {
		outcome = gitPushOutcome(err)
	}
	gitPushDeliveries.Add(ctx, 1, metric.WithAttributes(attrGitRepo.String(metricRepo(d.Repo)), attrOutcome.String(outcome)))
	return err
}

// The outcomes of a delivery, as the deliveries metric counts them.
const (
	gitPushStored    = "stored"
	gitPushDuplicate = "duplicate"
	gitPushStale     = "stale"
	gitPushRefused   = "refused"
	gitPushInvalid   = "invalid"
)

func gitPushOutcome(err error) string {
	switch {
	case errors.Is(err, ErrGitPushUnauthenticated):
		return gitPushRefused
	case errors.Is(err, ErrGitPushInvalid):
		return gitPushInvalid
	}
	return outcomeError
}

// metricRepo keeps the metric's repo dimension to the repositories the
// workspace reads: a path anyone may send adds no series.
func metricRepo(repo string) string {
	if isGitPushRepo(repo) {
		return repo
	}
	return "other"
}

func (r *GitPushReceiver) receive(ctx context.Context, d GitPushDelivery) (string, error) {
	p, err := r.authenticate(ctx, d)
	if err != nil {
		return "", err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	head, known, err := r.Store.GitPushHead(ctx, r.Slug, p.Repository.Name, p.Ref)
	if err != nil {
		return "", err
	}
	// The ref's last push again, by the same account: a redelivery
	// (Gitea's "Resend" gives it a new delivery id). The same range pushed
	// by another account, after an undo whose delivery was missed, is a
	// push of its own. A head that names no account (none recorded) is
	// taken for the same.
	if known && head.Before == p.Before && head.After == p.After && (head.PusherID == 0 || head.PusherID == p.Pusher.ID) {
		return gitPushDuplicate, nil
	}
	client, err := r.client(ctx)
	if err != nil {
		return "", err
	}
	push := GitPush{
		Repo: p.Repository.Name, Ref: p.Ref, Before: p.Before, After: p.After,
		DefaultBranch: p.Repository.DefaultBranch != "" && p.Ref == "refs/heads/"+p.Repository.DefaultBranch,
		PusherID:      p.Pusher.ID, PusherLogin: p.Pusher.Login,
		Source: GitPushFromWebhook, Delivery: d.ID, ReceivedAt: r.clock(),
	}
	return r.record(ctx, client, push, p.Repository.DefaultBranch, head, known)
}

// record lists the push's commits (and a gap's before it) and stores them.
func (r *GitPushReceiver) record(ctx context.Context, client RepoPushHistoryClient, push GitPush, defaultBranch string, head GitPushHead, known bool) (string, error) {
	stale, err := r.olderThanHead(ctx, client, push, head, known)
	if err != nil {
		// The head's after may be gone (a missed force-push, then git's gc):
		// failing then would leave the ref's record stuck, so the push is
		// taken as new. Any other failure fails the delivery: taking it as
		// new could move the head back to a late delivery's after; the
		// next delivery to the ref fills the push in as a gap (unless
		// this is a new ref's first push, which has no head to compare).
		gone, gerr := r.commitGone(ctx, client, push.Repo, head.After)
		if gerr != nil || !gone {
			return "", fmt.Errorf("compare a push to %s with the ref's last one: %w", push.Repo, err)
		}
		r.warn(ctx, "push webhook: the ref's last push is gone from git; the push is taken as new", push.Repo, err)
		stale = false
	}
	var rows []GitPush
	if !stale {
		if rows, err = r.missedBefore(ctx, client, push, head, known); err != nil {
			return "", err
		}
	}
	shas, err := r.walkPush(ctx, client, push, defaultBranch, head, known)
	if err != nil {
		return "", fmt.Errorf("list the commits of a push to %s: %w", push.Repo, err)
	}
	own := pushRows(push, shas)
	rows = append(rows, own...)
	// What was gathered is stored even when the listing used up the
	// delivery's time.
	storeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), gitPushStoreTimeout)
	defer cancel()
	if stale {
		// A late delivery, or one replayed after its rows were pruned:
		// it may replace what a gap filled in from the feed, and moves
		// nothing (no gap is filled, the head stays).
		return gitPushStale, r.Store.UpgradeGitPushes(storeCtx, r.Slug, rows, gitPushEvents(own)[0])
	}
	next := GitPushHead{Repo: push.Repo, Ref: push.Ref, Before: push.Before, After: push.After, Delivery: push.Delivery, PusherID: push.PusherID}
	return gitPushStored, r.Store.RecordGitPushes(storeCtx, r.Slug, rows, gitPushEvents(rows), next)
}

// commitGone reports whether sha (a ref's last after or tip) is gone from
// the repository.
func (r *GitPushReceiver) commitGone(ctx context.Context, client RepoPushHistoryClient, repo, sha string) (bool, error) {
	exists, err := client.CommitExists(ctx, repo, sha)
	return !exists, err
}

// gitPushEvents are the pushes rows were gathered from, in the order they
// first appear: the rows of one push share its range, its pusher and its
// delivery (a gap's are one push per feed entry, and one for what the feed
// did not attribute).
func gitPushEvents(rows []GitPush) []GitPushEvent {
	var out []GitPushEvent
	seen := map[GitPushEvent]bool{}
	for _, p := range rows {
		ev := GitPushEvent{
			Repo: p.Repo, Ref: p.Ref, Before: p.Before, After: p.After, DefaultBranch: p.DefaultBranch,
			PusherID: p.PusherID, PusherLogin: p.PusherLogin, Source: p.Source, Delivery: p.Delivery,
		}
		if seen[ev] {
			continue
		}
		seen[ev] = true
		ev.ReceivedAt = p.ReceivedAt
		out = append(out, ev)
	}
	return out
}

// olderThanHead reports whether push is older than the ref's head: its
// before is not the head's after, and the head already has its after. That
// is a late delivery, or an old one replayed; a push that brings what the
// head does not have came after missed ones (a gap). A deletion, or a head
// that is one, is never older.
func (r *GitPushReceiver) olderThanHead(ctx context.Context, client RepoPushHistoryClient, push GitPush, head GitPushHead, known bool) (bool, error) {
	if !known || head.After == push.Before || isZeroSHA(head.After) || isZeroSHA(push.After) {
		return false, nil
	}
	if head.After == push.After {
		return true, nil
	}
	shas, _, err := client.ListCommitRange(ctx, push.Repo, push.After, head.After, 1, 1)
	if err != nil {
		return false, err
	}
	return len(shas) == 0, nil
}

// walkPush lists the commits push brought. A new ref other than the
// default branch (before all zeros) brought what the default branch does
// not have: its history others pushed, or it predates the webhook. The
// default branch made anew brought what the ref's last known tip did not
// have (git_push_heads, which the retention sweep keeps); with no tip, or
// one gone from git, it is walked until a commit a stored push brought. So
// is a new ref whose repository has no default branch yet (a first push to
// an empty repository): Gitea makes the first branch pushed the default,
// but a payload may still name one that does not exist, and the commits
// API fails on a not it cannot resolve.
func (r *GitPushReceiver) walkPush(ctx context.Context, client RepoPushHistoryClient, push GitPush, defaultBranch string, head GitPushHead, known bool) ([]string, error) {
	switch {
	case !isZeroSHA(push.Before):
		return r.walk(ctx, client, push.Repo, push.After, push.Before, "")
	case push.DefaultBranch || defaultBranch == "":
		return r.walkFromTip(ctx, client, push, lastTip(head, known))
	}
	return r.walkPastDefault(ctx, client, push, defaultBranch)
}

// walkFromTip lists what a new ref brought past tip, its last known one;
// with none, or one gone from git, until a known commit.
func (r *GitPushReceiver) walkFromTip(ctx context.Context, client RepoPushHistoryClient, push GitPush, tip string) ([]string, error) {
	if tip != "" {
		shas, err := r.walk(ctx, client, push.Repo, push.After, tip, "")
		if err == nil {
			return shas, nil
		}
		// Walked until known only when the tip is gone from git: a
		// failure of Gitea's would credit the ref's whole old history,
		// pruned rows and all, to this pusher.
		if gone, gerr := r.commitGone(ctx, client, push.Repo, tip); gerr != nil || !gone {
			return nil, err
		}
	}
	return r.walk(ctx, client, push.Repo, push.After, push.Before, "")
}

// walkPastDefault lists what a new branch brought that the default branch
// does not have; until a known commit when the default branch does not
// exist.
func (r *GitPushReceiver) walkPastDefault(ctx context.Context, client RepoPushHistoryClient, push GitPush, defaultBranch string) ([]string, error) {
	exists, lookupErr := client.BranchExists(ctx, push.Repo, defaultBranch)
	if lookupErr == nil && !exists {
		return r.walk(ctx, client, push.Repo, push.After, push.Before, "")
	}
	shas, err := r.walk(ctx, client, push.Repo, push.After, push.Before, "refs/heads/"+defaultBranch)
	if err != nil && lookupErr != nil {
		// The lookup failed, and so did the walk past the default branch:
		// asked again, a default branch that does not exist is no reason
		// to lose the push.
		if exists, again := client.BranchExists(ctx, push.Repo, defaultBranch); again == nil && !exists {
			return r.walk(ctx, client, push.Repo, push.After, push.Before, "")
		}
	}
	return shas, err
}

// lastTip is the commit the ref last pointed at, as its head records it: a
// deletion's before, else the head's after; "" when none is known.
func lastTip(head GitPushHead, known bool) string {
	switch {
	case !known:
		return ""
	case isFullSHA(head.After) && !isZeroSHA(head.After):
		return head.After
	case isFullSHA(head.Before) && !isZeroSHA(head.Before):
		return head.Before
	}
	return ""
}

// gitPushStoreTimeout bounds the write of a delivery's rows.
const gitPushStoreTimeout = 30 * time.Second

// authenticate checks the signature of the webhook of the repository the
// address names over the raw body, and only then reads the payload, which
// must be a push to that repository.
func (r *GitPushReceiver) authenticate(ctx context.Context, d GitPushDelivery) (*pushPayload, error) {
	if !isGitPushRepo(d.Repo) {
		return nil, ErrGitPushUnauthenticated
	}
	hook, err := r.Store.GetGitPushWebhook(ctx, r.Slug, d.Repo)
	if err != nil {
		return nil, fmt.Errorf("read the push webhook of %s: %w", d.Repo, err)
	}
	if hook == nil {
		return nil, ErrGitPushUnauthenticated
	}
	if !validGitPushSignature(hook.Secret, d.Signature, d.Body) {
		r.Watch.refused(ctx, d.Repo)
		return nil, ErrGitPushUnauthenticated
	}
	r.Watch.signed(d.Repo)
	// Signed: from here the payload is Gitea's.
	var p pushPayload
	if err := json.Unmarshal(d.Body, &p); err != nil || p.Repository.Name != d.Repo || !p.valid(r.Owner) {
		return nil, ErrGitPushInvalid
	}
	return &p, nil
}

// valid: a push to a ref of a repository of owner ("" any), between two
// commits.
func (p *pushPayload) valid(owner string) bool {
	return (owner == "" || p.Repository.Owner.Login == owner) &&
		strings.HasPrefix(p.Ref, "refs/") && isFullSHA(p.Before) && isFullSHA(p.After)
}

// missedBefore is the rows of the pushes missed before push: none unless
// the ref's head is not push's before. A new ref (before all zeros) has
// none: its deletion sent no push.
func (r *GitPushReceiver) missedBefore(ctx context.Context, client RepoPushHistoryClient, push GitPush, head GitPushHead, known bool) ([]GitPush, error) {
	if isZeroSHA(push.Before) || !known || head.After == push.Before || isZeroSHA(head.After) {
		return nil, nil
	}
	return r.fillGap(ctx, client, push, head.After), nil
}

func (r *GitPushReceiver) clock() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

// client is the box Gitea client, with the workspace's own git credential.
func (r *GitPushReceiver) client(ctx context.Context) (RepoPushHistoryClient, error) {
	ws, err := r.Workspaces.GetWorkspace(ctx, r.Slug)
	if err != nil {
		return nil, fmt.Errorf("get workspace: %w", err)
	}
	cred, err := r.Credentials.GetBoxGitCredential(ctx, r.Slug)
	if err != nil {
		return nil, fmt.Errorf("box git credential: %w", err)
	}
	return r.NewClient(ws.BoxGiteaURL(), cred.Username, cred.Token), nil
}

// walk lists the commits after brought and before did not have, newest
// first. A new ref (before all zeros) lists what newRef (the default
// branch) does not have, or, with newRef "" (the default branch itself
// made anew), walks after's history until it reaches a commit a stored
// push already brought; a deleted one (after all zeros) brought none.
func (r *GitPushReceiver) walk(ctx context.Context, client RepoPushHistoryClient, repo, after, before, newRef string) ([]string, error) {
	if isZeroSHA(after) {
		return nil, nil
	}
	base := rangeBase(before, newRef)
	var out []string
	for page := 1; len(out) < gitPushWalkMax; page++ {
		shas, more, err := client.ListCommitRange(ctx, repo, after, base, page, gitPushPage)
		if err != nil {
			return nil, err
		}
		stop := false
		if base == "" {
			if shas, stop, err = r.untilKnown(ctx, repo, shas); err != nil {
				return nil, err
			}
		}
		out = appendCapped(out, shas)
		if stop || !more || len(shas) == 0 {
			break
		}
	}
	if len(out) == gitPushWalkMax {
		r.warn(ctx, "push webhook: a push brought more commits than are recorded", repo, fmt.Errorf("%d recorded", gitPushWalkMax))
	}
	return out, nil
}

// rangeBase is the commits API's not for a push's before: newRef for a new
// ref.
func rangeBase(before, newRef string) string {
	if isZeroSHA(before) {
		return newRef
	}
	return before
}

// untilKnown cuts shas before the first commit a stored push brought.
func (r *GitPushReceiver) untilKnown(ctx context.Context, repo string, shas []string) ([]string, bool, error) {
	if len(shas) == 0 {
		return shas, false, nil
	}
	known, err := r.Store.KnownGitPushCommits(ctx, r.Slug, repo, shas)
	if err != nil {
		return nil, false, err
	}
	for i, s := range shas {
		if known[s] {
			return shas[:i], true, nil
		}
	}
	return shas, false, nil
}

func appendCapped(out, more []string) []string {
	if room := gitPushWalkMax - len(out); len(more) > room {
		more = more[:room]
	}
	return append(out, more...)
}

// fillGap lists the commits of the pushes missed between last (the ref's
// last stored after) and push.Before, and attributes each from the activity
// feed. Best-effort: a failure leaves the gap unrecorded and is logged.
func (r *GitPushReceiver) fillGap(ctx context.Context, client RepoPushHistoryClient, push GitPush, last string) []GitPush {
	gap, err := r.walk(ctx, client, push.Repo, push.Before, last, "")
	if err != nil {
		r.warn(ctx, "push webhook: list the commits of missed pushes", push.Repo, err)
		return nil
	}
	if len(gap) == 0 {
		return nil
	}
	if r.Logger != nil {
		r.Logger.WarnContext(ctx, "push webhook: deliveries were missed; their commits are attributed from the activity feed",
			"repo", push.Repo, "ref", push.Ref, "commits", len(gap))
	}
	missing := make(map[string]bool, len(gap))
	for _, s := range gap {
		missing[s] = true
	}
	base := GitPush{
		Repo: push.Repo, Ref: push.Ref, Before: last, After: push.Before, DefaultBranch: push.DefaultBranch,
		Source: GitPushFromFeed, ReceivedAt: push.ReceivedAt,
	}
	rows := r.fromFeed(ctx, client, base, missing)
	// What the feed does not show stays unattributed: unverified.
	for _, s := range gap {
		if missing[s] {
			row := base
			row.SHA = s
			rows = append(rows, row)
		}
	}
	return rows
}

// fromFeed attributes the missing commits from the feed's pushes to the
// ref that name their account, and takes each it attributes out of missing.
func (r *GitPushReceiver) fromFeed(ctx context.Context, client RepoPushHistoryClient, base GitPush, missing map[string]bool) []GitPush {
	var rows []GitPush
	for page := 1; page <= gitPushFeedPages && len(missing) > 0; page++ {
		acts, err := client.ListRepoActivity(ctx, base.Repo, page, gitPushPage)
		if err != nil {
			r.warn(ctx, "push webhook: read the activity feed", base.Repo, err)
			break
		}
		for _, a := range acts {
			rows = append(rows, r.fromActivity(ctx, client, base, a, missing)...)
		}
		if len(acts) < gitPushPage {
			break
		}
	}
	return rows
}

// fromActivity is the rows of the missing commits one feed entry
// attributes: a push to the ref that names its account.
func (r *GitPushReceiver) fromActivity(ctx context.Context, client RepoPushHistoryClient, base GitPush, a RepoActivity, missing map[string]bool) []GitPush {
	if a.OpType != "commit_repo" || a.RefName != base.Ref || a.ActorLogin == "" {
		return nil
	}
	var rows []GitPush
	for _, s := range r.activityCommits(ctx, client, base.Repo, a, missing) {
		row := base
		row.SHA, row.PusherID, row.PusherLogin = s, a.ActorID, a.ActorLogin
		if a.Before != "" && a.After != "" {
			row.Before, row.After = a.Before, a.After
		}
		rows = append(rows, row)
		delete(missing, s)
	}
	return rows
}

// activityCommits are the commits of one feed entry that are still missing:
// its range listed through the commits API when the entry carries one and
// its head is missing, else the commits it lists.
func (r *GitPushReceiver) activityCommits(ctx context.Context, client RepoPushHistoryClient, repo string, a RepoActivity, missing map[string]bool) []string {
	listed := a.Commits
	if isFullSHA(a.Before) && isFullSHA(a.After) && missing[a.After] {
		if shas, err := r.walk(ctx, client, repo, a.After, a.Before, ""); err == nil {
			listed = shas
		}
	}
	var out []string
	for _, s := range listed {
		if missing[s] {
			out = append(out, s)
		}
	}
	return out
}

func (r *GitPushReceiver) warn(ctx context.Context, msg, repo string, err error) {
	if r.Logger != nil {
		r.Logger.WarnContext(ctx, msg, "repo", repo, "err", err)
	}
}

// pushRows are the rows of one push: one per commit, or the push alone.
func pushRows(push GitPush, shas []string) []GitPush {
	if len(shas) == 0 {
		return []GitPush{push}
	}
	rows := make([]GitPush, 0, len(shas))
	for _, s := range shas {
		row := push
		row.SHA = s
		rows = append(rows, row)
	}
	return rows
}

// validGitPushSignature checks X-Gitea-Signature: the hex HMAC-SHA256 of the
// body under the hook's secret.
func validGitPushSignature(secret, signature string, body []byte) bool {
	if secret == "" || signature == "" {
		return false
	}
	got, err := hex.DecodeString(signature)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	return hmac.Equal(got, mac.Sum(nil))
}

func isGitPushRepo(repo string) bool {
	for _, r := range gitPushRepos {
		if r == repo {
			return true
		}
	}
	return false
}

// isFullSHA is a full SHA-1 or SHA-256 object name.
func isFullSHA(s string) bool {
	return (len(s) == 40 || len(s) == 64) && isCommitSHA(s)
}

// isZeroSHA is git's "no commit": a new ref's before, a deleted one's after.
func isZeroSHA(s string) bool {
	return s != "" && strings.Trim(s, "0") == ""
}

// FillGitPushers sets, on each git event that does not name one yet, who
// pushed the newest commit it lists (README § "The audit trail"). An
// adoption may be written before its push's delivery is stored, and a gap is
// filled only when the next delivery arrives, so the trail is read with the
// records as they are now. Best-effort: a failure fills nothing.
func FillGitPushers(ctx context.Context, store GitPusherReader, customerSlug string, events []AuditEvent) {
	if store == nil {
		return
	}
	var refs []GitCommitRef
	for i := range events {
		if ref, ok := pusherRef(&events[i]); ok {
			refs = append(refs, ref)
		}
	}
	if len(refs) == 0 {
		return
	}
	pushers, err := store.GitPushers(ctx, customerSlug, refs)
	if err != nil {
		return
	}
	for i := range events {
		if ref, ok := pusherRef(&events[i]); ok {
			if p, found := pushers[ref]; found {
				fillPusher(&events[i].Detail, p)
			}
		}
	}
}

// fillPusher sets the record's pusher on d unless d's own is final
// (foreignCommits stores only a signed push to the default branch), and
// every push: a later one may have been added since.
func fillPusher(d *AuditDetail, p GitPusher) {
	if d.PusherSource == "" {
		d.Pusher, d.PusherSource = p.Login, p.Source
	}
	d.Pushes, d.PushesTruncated = nil, p.PushesTruncated
	for _, ps := range p.Pushes {
		d.Pushes = append(d.Pushes, AuditPush{Pusher: ps.Login, Source: ps.Source, Ref: ps.Ref, ReceivedAt: ps.ReceivedAt})
	}
}

// pusherRef is the commit whose pushers a git event names: the newest it
// lists, in the repository of its file.
func pusherRef(ev *AuditEvent) (GitCommitRef, bool) {
	if ev.Actor.Kind != AuditActorGit || len(ev.Commits) == 0 || len(ev.Detail.Files) == 0 {
		return GitCommitRef{}, false
	}
	return GitCommitRef{Repo: ev.Detail.Files[0].Repo, SHA: ev.Commits[0]}, true
}
