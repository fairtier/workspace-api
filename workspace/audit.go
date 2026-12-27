package workspace

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/netip"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/fairtier/workspace-api/core"
)

// The audit trail (workspace as code, step 6): every change to the
// workspace's configuration made through workspace-api, by any client, is an
// AuditEvent in the workspace's own Postgres. README § "The audit trail" has
// what it covers and what it cannot; docs/mcp.md § "Audit" has MCP's part.
//
// A change is recorded in two phases around the work: Begin inserts the row
// as pending before anything is changed, and a failure to insert refuses the
// change (fail-closed); Finish completes it with the outcome, the versions
// and the commits it made. A row left pending (the process died, or the
// completion could not be written) becomes "unknown" after
// AuditPendingTimeout: the change may or may not have happened, and the
// resource's version (or git, for a file) says which.
//
// What is recorded is built by code that names each field; nothing here
// serialises a request, a response or an error. Values are never recorded
// beyond the resource's identity and versions: a secret field is a keyed
// fingerprint, SQL is its kind and size, a file is its repo, path and blobs.

// AuditCategory groups events by what they are about.
type AuditCategory string

const (
	// AuditChange is a change to the workspace's configuration.
	AuditChange AuditCategory = "change"
	// AuditCredential is a change to who or what may reach the workspace:
	// access tokens, catalog users, the push mirror, the OAuth client, a
	// Google grant.
	AuditCredential AuditCategory = "credential"
	// AuditAccess is an MCP tool call by an agent's credential that changed
	// nothing (a read tool). It records the call, never the data returned.
	AuditAccess AuditCategory = "access"
	// AuditSystem is what the workspace did on its own or on git's behalf:
	// an adopted git edit, a converge that committed.
	AuditSystem AuditCategory = "system"
)

// AuditOutcome is how an event ended.
type AuditOutcome string

const (
	AuditPending  AuditOutcome = "pending"
	AuditOK       AuditOutcome = "ok"
	AuditDenied   AuditOutcome = "denied"
	AuditInvalid  AuditOutcome = "invalid"
	AuditConflict AuditOutcome = "conflict"
	AuditFailed   AuditOutcome = "failed"
	// AuditUnknown: the row was never completed. The change may have
	// happened.
	AuditUnknown AuditOutcome = "unknown"
)

// Who made an event.
const (
	AuditActorPerson = "person"
	AuditActorToken  = "token"
	AuditActorGit    = "git"
	AuditActorSystem = "system"
)

// The credential an event was made with.
const (
	AuditCredSignIn      = "sign_in"
	AuditCredAccessToken = "access_token"
	AuditCredOAuthGrant  = "oauth_grant"
	AuditCredGitPush     = "git_push"
	AuditCredNone        = "none"
)

// The client an event came through.
const (
	AuditClientConsole = "console"
	AuditClientAPI     = "api"
	AuditClientMCP     = "mcp"
	AuditClientGit     = "git"
	AuditClientSystem  = "system"
)

// AuditPendingTimeout is how long a row may stay pending before the sweep
// calls its outcome unknown.
const AuditPendingTimeout = 15 * time.Minute

// auditDetailMax bounds an event's detail (its JSON encoding).
const auditDetailMax = 8 << 10

// auditTextMax bounds one free-text column (labels, the user agent).
const auditTextMax = 200

// AuditActor is who made an event, and through what.
type AuditActor struct {
	Kind  string
	ID    string
	Label string
	// CredentialKind/ID/Label name the credential, never its secret: a
	// token's id and "ftw_1a2b3c4d… (laptop)", an OAuth client's id.
	CredentialKind  string
	CredentialID    string
	CredentialLabel string
	Client          string
	// UserAgent and CorrelationID are as the client sent them: claimed.
	UserAgent     string
	ClientIP      netip.Addr
	CorrelationID string
}

// AuditSecret is a secret field a request sent: whether it was set and, with
// a keyed fingerprinter, a fingerprint that compares only within one
// CREDENTIAL_ENCRYPTION_KEY. Never the value.
type AuditSecret struct {
	Field       string `json:"field"`
	Fingerprint string `json:"fingerprint,omitempty"`
}

// AuditFile is a repository file an event wrote, deleted or adopted.
type AuditFile struct {
	Repo string `json:"repo"`
	Path string `json:"path"`
	// Branch is the branch the commit is on when it is not the default one
	// (a proposal's, proposal.go).
	Branch     string `json:"branch,omitempty"`
	BlobBefore string `json:"blob_before,omitempty"`
	BlobAfter  string `json:"blob_after,omitempty"`
	Commit     string `json:"commit,omitempty"`
	Deleted    bool   `json:"deleted,omitempty"`
}

// AuditPush is one push of a commit, as the workspace's Gitea reported it.
type AuditPush struct {
	// Pusher is "" when the record does not name the account.
	Pusher     string    `json:"pusher,omitempty"`
	Source     string    `json:"source"`
	Ref        string    `json:"ref"`
	ReceivedAt time.Time `json:"received_at"`
}

// AuditSQL is a statement's kind and size. Never its text: a literal is where
// secrets and personal data sit.
type AuditSQL struct {
	Kind  string `json:"kind"`
	Bytes int    `json:"bytes"`
}

// AuditDetail is the bounded detail of an event. Every field is named here;
// nothing is copied from a request wholesale.
type AuditDetail struct {
	// Fields are the top-level request fields that were sent: "fields sent",
	// not "fields changed".
	Fields  []string      `json:"fields,omitempty"`
	Secrets []AuditSecret `json:"secrets,omitempty"`
	Files   []AuditFile   `json:"files,omitempty"`
	SQL     *AuditSQL     `json:"sql,omitempty"`
	RunID   string        `json:"run_id,omitempty"`
	// MintedBy, Scopes and ExpiresAt describe a minted token.
	MintedBy  string   `json:"minted_by,omitempty"`
	Scopes    []string `json:"scopes,omitempty"`
	ExpiresAt string   `json:"expires_at,omitempty"`
	// ClaimedAuthor is a git commit's author as written in the commit:
	// anyone with push access can write any name.
	ClaimedAuthor string `json:"claimed_author,omitempty"`
	// Pusher is the Gitea account that pushed the newest listed commit, as
	// the box's Gitea reported it (git_push.go); PusherSource says how
	// ("webhook", or "feed" for a missed delivery, where an empty Pusher
	// means the feed hid the account). Both empty: no push of it is known.
	Pusher       string `json:"pusher,omitempty"`
	PusherSource string `json:"pusher_source,omitempty"`
	// Pushes are every push known to have brought the newest listed commit,
	// oldest first (a push repeated after it was undone is one of its own):
	// at most GitPushesListed, the newest, PushesTruncated when there were
	// more. Read from the records whenever the trail is read
	// (FillGitPushers), never stored with the event.
	Pushes           []AuditPush `json:"pushes,omitempty"`
	PushesTruncated  bool        `json:"pushes_truncated,omitempty"`
	CommitsTotal     int         `json:"commits_total,omitempty"`
	CommitsTruncated bool        `json:"commits_truncated,omitempty"`
	// ErrorField is the request field a refusal named (a validation error).
	ErrorField string `json:"error_field,omitempty"`
	// Tool is the MCP tool a call went through.
	Tool string `json:"tool,omitempty"`
	// Truncated: the detail was cut to its size bound.
	Truncated bool `json:"truncated,omitempty"`
}

// AuditEvent is one row of the audit trail.
type AuditEvent struct {
	ID            string
	CustomerSlug  string
	ParentID      string
	OccurredAt    time.Time
	FinishedAt    *time.Time
	Category      AuditCategory
	Action        string
	Procedure     string
	Outcome       AuditOutcome
	ErrorCode     string
	Actor         AuditActor
	TraceID       string
	ResourceKind  string
	ResourceName  string
	ResourceUID   string
	VersionBefore string
	VersionAfter  string
	Commits       []string
	Detail        AuditDetail
}

// AuditCompletion is what Finish writes into a pending row.
type AuditCompletion struct {
	ID            string
	Outcome       AuditOutcome
	ErrorCode     string
	FinishedAt    time.Time
	ResourceName  string
	ResourceUID   string
	VersionBefore string
	VersionAfter  string
	Commits       []string
	Detail        AuditDetail
}

// AuditQuery filters ListAuditEvents. Empty fields do not filter.
type AuditQuery struct {
	CustomerSlug string
	// Before pages: only events with an id below it (ids are time-ordered).
	Before       string
	Limit        int
	ResourceKind string
	ResourceName string
	ResourceUID  string
	ActorID      string
	CredentialID string
	Categories   []AuditCategory
	Since, Until time.Time
	// VisibleTo, when set, limits the events to what a member who is not an
	// administrator may see: change and system events, plus any event they
	// made or made with a credential they own. AuditVisibility says how.
	VisibleTo *AuditVisibility
}

// AuditVisibility is the non-administrator's view of the trail.
type AuditVisibility struct {
	// ActorIDs and CredentialIDs are the caller's own: their subject, and
	// the tokens they own.
	ActorIDs      []string
	CredentialIDs []string
}

// AuditRetention is how long events are kept.
type AuditRetention struct {
	// Days applies to change, credential and system events; AccessDays to
	// access events.
	Days, AccessDays int
	// MaxRows caps the table: above it the oldest access events go first,
	// then the oldest of the rest.
	MaxRows int64
}

// DefaultAuditRetention keeps changes for 400 days and access events for 90,
// under a cap of two million rows.
var DefaultAuditRetention = AuditRetention{Days: 400, AccessDays: 90, MaxRows: 2_000_000}

// ErrAuditEventNotFound is a GetAuditEvent miss.
var ErrAuditEventNotFound = errors.New("audit event not found")

// ErrAuditUnavailable refuses a change whose audit row could not be written.
var ErrAuditUnavailable = errors.New("the audit log is unavailable; nothing was changed")

// AuditLog is the trail's store. postgres.Repository implements it.
type AuditLog interface {
	InsertAuditEvent(ctx context.Context, ev *AuditEvent) error
	CompleteAuditEvent(ctx context.Context, c AuditCompletion) error
	ListAuditEvents(ctx context.Context, q AuditQuery) ([]AuditEvent, error)
	GetAuditEvent(ctx context.Context, customerSlug, id string) (*AuditEvent, error)
	// KnownAuditCommits returns which of shas some event of the workspace
	// already lists.
	KnownAuditCommits(ctx context.Context, customerSlug string, shas []string) (map[string]bool, error)
	// PruneAuditEvents deletes what retention no longer keeps.
	PruneAuditEvents(ctx context.Context, r AuditRetention, now time.Time) (int64, error)
	// ExpirePendingAuditEvents turns pending rows older than olderThan into
	// unknown ones.
	ExpirePendingAuditEvents(ctx context.Context, olderThan time.Time) (int64, error)
}

// Auditor writes the trail. A nil *Auditor records nothing and refuses
// nothing, which is how a deployment without one (and most tests) runs.
type Auditor struct {
	Log AuditLog
	// Workspaces resolves the caller's workspace for the row's customer slug.
	Workspaces Resolver
	// Fingerprint keys the fingerprints of secret fields. A keyless one
	// (no CREDENTIAL_ENCRYPTION_KEY) records that a secret was sent, with
	// no fingerprint: an unkeyed hash of a low-entropy secret is a guessing
	// oracle.
	Fingerprint CredentialFingerprinter
	// Keyed reports whether Fingerprint is keyed.
	Keyed bool
	// Members, optional, labels a person a token acts for.
	Members MemberDirectory
	// Pushers, optional, names who pushed the commits a git event lists.
	Pushers GitPusherReader
	Logger  *slog.Logger
	now     func() time.Time
}

func (a *Auditor) clock() time.Time {
	if a.now != nil {
		return a.now()
	}
	return time.Now()
}

func (a *Auditor) failed(ctx context.Context, phase string, err error, ev *AuditEvent) {
	auditWriteFailures.Add(ctx, 1, metric.WithAttributes(attribute.String("workspace.audit.phase", phase)))
	if a.Logger != nil {
		a.Logger.ErrorContext(ctx, "audit: write failed", "phase", phase, "action", ev.Action, "event", ev.ID, "err", err)
	}
}

// SecretFingerprint is the keyed fingerprint of a secret field's value, or ""
// when the fingerprinter is keyless.
func (a *Auditor) SecretFingerprint(field string, value []byte) string {
	if a == nil || !a.Keyed || a.Fingerprint == nil {
		return ""
	}
	fp := a.Fingerprint.Fingerprint([]byte("audit-secret-v1"), []byte(field), value)
	if len(fp) > 32 {
		fp = fp[:32]
	}
	return fp
}

// CustomerSlugFor is the workspace the caller acts in, or "" when the
// resolver does not know them (the call will be refused anyway).
func (a *Auditor) CustomerSlugFor(ctx context.Context, caller string) string {
	if a == nil || a.Workspaces == nil || caller == "" {
		return ""
	}
	ws, err := a.Workspaces.GetWorkspaceByUser(ctx, core.UserID(caller))
	if err != nil {
		return ""
	}
	return ws.Slug
}

// PersonLabel is how a person is shown in the trail, asked of the member
// directory; "" when it cannot say.
func (a *Auditor) PersonLabel(ctx context.Context, subject string) string {
	if a == nil || a.Members == nil || subject == "" {
		return ""
	}
	m, err := a.Members.GetMember(ctx, core.UserID(subject))
	if err != nil {
		return ""
	}
	return m.Label()
}

func (a *Auditor) prepare(ctx context.Context, ev *AuditEvent) {
	if ev.ID == "" {
		ev.ID = newAuditID()
	}
	if ev.OccurredAt.IsZero() {
		ev.OccurredAt = a.clock()
	}
	if ev.TraceID == "" {
		if sc := trace.SpanContextFromContext(ctx); sc.HasTraceID() {
			ev.TraceID = sc.TraceID().String()
		}
	}
	sanitizeAuditEvent(ev)
}

// Begin inserts ev as pending and returns a context carrying its scope, which
// every commit made under it is attributed to. A failure to insert is
// ErrAuditUnavailable, and the caller must not make the change.
func (a *Auditor) Begin(ctx context.Context, ev *AuditEvent) (context.Context, *AuditScope, error) {
	if a == nil || a.Log == nil {
		return ctx, nil, nil
	}
	ev.Outcome = AuditPending
	a.prepare(ctx, ev)
	if err := a.Log.InsertAuditEvent(ctx, ev); err != nil {
		// The cause is logged, never returned: it can name the database.
		a.failed(ctx, "begin", err, ev)
		return ctx, nil, ErrAuditUnavailable
	}
	s := &AuditScope{auditor: a, event: ev, childAction: "converge.heal"}
	return ContextWithAuditScope(ctx, s), s, nil
}

// Record writes one finished event (an MCP read, a refused adoption). It
// changes nothing, so a failure is logged and counted, never returned.
func (a *Auditor) Record(ctx context.Context, ev *AuditEvent) {
	if a == nil || a.Log == nil {
		return
	}
	if ev.Outcome == "" || ev.Outcome == AuditPending {
		ev.Outcome = AuditOK
	}
	a.prepare(ctx, ev)
	if ev.FinishedAt == nil {
		t := ev.OccurredAt
		ev.FinishedAt = &t
	}
	if err := a.Log.InsertAuditEvent(context.WithoutCancel(ctx), ev); err != nil {
		a.failed(ctx, "record", err, ev)
	}
}

// SystemScope returns ctx carrying a scope for work the workspace does on its
// own (a sweep, the startup converge): it writes no row itself, and every
// file it commits becomes an event of its own, with action and the
// component as its actor. A nil Auditor returns ctx unchanged.
func (a *Auditor) SystemScope(ctx context.Context, component, action string) context.Context {
	if a == nil || a.Log == nil {
		return ctx
	}
	return ContextWithAuditScope(ctx, &AuditScope{
		auditor:     a,
		virtual:     true,
		childAction: action,
		childActor: AuditActor{
			Kind: AuditActorSystem, ID: component, CredentialKind: AuditCredNone, Client: AuditClientSystem,
		},
	})
}

// newAuditID is a UUIDv7: time-ordered, so ids page in time order.
func newAuditID() string {
	id, err := uuid.NewV7()
	if err != nil {
		return uuid.NewString()
	}
	return id.String()
}

// AuditScope is one event in progress, and the context the work runs under.
// Commits made under it are collected into it (its own resource's files) or
// become child events of their own (every other file).
type AuditScope struct {
	auditor *Auditor
	// event is nil for a virtual (system) scope.
	event   *AuditEvent
	virtual bool
	// childAction and childActor describe the events this scope's other
	// commits become.
	childAction string
	childActor  AuditActor

	mu       sync.Mutex
	finished bool
	commits  []string
	files    []AuditFile
	// claimedName and claimedUID: the resource a create's event learned
	// from the save it runs (its slug is derived, not sent).
	claimedName, claimedUID string
}

type auditScopeKey struct{}

// ContextWithAuditScope returns ctx carrying s.
func ContextWithAuditScope(ctx context.Context, s *AuditScope) context.Context {
	if s == nil {
		return ctx
	}
	return context.WithValue(ctx, auditScopeKey{}, s)
}

// AuditScopeFromContext returns the scope the work runs under, or nil.
func AuditScopeFromContext(ctx context.Context) *AuditScope {
	s, _ := ctx.Value(auditScopeKey{}).(*AuditScope)
	return s
}

// DetachedAuditContext is a fresh background context that keeps ctx's audit
// scope, for work that outlives the request (the demo's loader): its commits
// stay attributed to the request's event.
func DetachedAuditContext(ctx context.Context) context.Context {
	return ContextWithAuditScope(context.Background(), AuditScopeFromContext(ctx))
}

// ID is the scope's event id, or "" for a virtual or nil scope.
func (s *AuditScope) ID() string {
	if s == nil || s.event == nil {
		return ""
	}
	return s.event.ID
}

// Event is the scope's event as begun (read-only), or nil.
func (s *AuditScope) Event() *AuditEvent {
	if s == nil {
		return nil
	}
	return s.event
}

// SetChildAction names the events this scope's other commits become.
func (s *AuditScope) SetChildAction(action string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.childAction = action
	s.mu.Unlock()
}

// owns reports whether a commit of repo/path belongs to the scope's own
// event: the file of its own resource, while it is still open.
func (s *AuditScope) owns(ctx context.Context, repo, path string) bool {
	if s.event == nil || s.virtual {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finished || s.event.ResourceKind == "" {
		return false
	}
	kind, name := AuditResourceForPath(repo, path)
	if kind != s.event.ResourceKind {
		return false
	}
	switch {
	case s.event.ResourceName != "":
		return name == s.event.ResourceName
	case s.claimedName != "":
		return name == s.claimedName
	}
	// A create names no slug; the save it runs says which file is its own.
	saved, ok := savedOf(ctx, planeOfKind(kind))
	if !ok || saved.name != name {
		return false
	}
	s.claimedName, s.claimedUID = saved.name, saved.id
	return true
}

// planeOfKind is the mirror plane of a resource kind's definition files.
func planeOfKind(kind string) string {
	switch kind {
	case "pipeline":
		return planePipelines
	case "transformation":
		return planeTransformations
	case "workflow":
		return planeWorkflows
	}
	return ""
}

// addCommit attributes one commit to the scope's own event.
func (s *AuditScope) addCommit(f AuditFile) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if f.Commit != "" {
		s.commits = append(s.commits, f.Commit)
	}
	s.files = append(s.files, f)
}

// child begins the event a commit of repo/path becomes when the scope does
// not own it.
func (s *AuditScope) child(ctx context.Context, repo, path string) (*AuditScope, error) {
	s.mu.Lock()
	action := s.childAction
	s.mu.Unlock()
	ev := &AuditEvent{Category: AuditSystem, Action: action}
	if s.event != nil {
		ev.CustomerSlug = s.event.CustomerSlug
		ev.ParentID = s.event.ID
		ev.Actor = AuditActor{Kind: AuditActorSystem, ID: "converge", CredentialKind: AuditCredNone, Client: AuditClientSystem}
		ev.Procedure = s.event.Procedure
	} else {
		ev.Actor = s.childActor
	}
	ev.ResourceKind, ev.ResourceName = AuditResourceForPath(repo, path)
	if ev.CustomerSlug == "" {
		ev.CustomerSlug = auditSlugFromContext(ctx)
	}
	_, c, err := s.auditor.Begin(ctx, ev)
	return c, err
}

// Finish completes the scope's event. outcome and code are how the work
// ended; fill, when set, adds what only the end knows (the uid of a created
// resource, the version after). Written without the caller's cancellation
// and retried once, so a client hanging up does not lose it; a failure
// leaves the row pending, for the sweep to call unknown.
func (s *AuditScope) Finish(ctx context.Context, outcome AuditOutcome, code string, fill func(*AuditCompletion)) {
	if s == nil || s.event == nil || s.auditor == nil {
		return
	}
	s.mu.Lock()
	if s.finished {
		s.mu.Unlock()
		return
	}
	s.finished = true
	commits := append([]string(nil), s.commits...)
	files := append([]AuditFile(nil), s.files...)
	claimedName, claimedUID := s.claimedName, s.claimedUID
	s.mu.Unlock()

	ev := s.event
	c := AuditCompletion{
		ID: ev.ID, Outcome: outcome, ErrorCode: code, FinishedAt: s.auditor.clock(),
		ResourceName: ev.ResourceName, ResourceUID: ev.ResourceUID,
		VersionBefore: ev.VersionBefore, VersionAfter: ev.VersionAfter,
		Commits: append(append([]string(nil), ev.Commits...), commits...),
		Detail:  ev.Detail,
	}
	c.Detail.Files = append(append([]AuditFile(nil), ev.Detail.Files...), files...)
	if c.ResourceName == "" {
		c.ResourceName = claimedName
	}
	if c.ResourceUID == "" {
		c.ResourceUID = claimedUID
	}
	if fill != nil {
		fill(&c)
	}
	sanitizeCompletion(&c)
	ctx = context.WithoutCancel(ctx)
	err := s.auditor.Log.CompleteAuditEvent(ctx, c)
	if err != nil {
		err = s.auditor.Log.CompleteAuditEvent(ctx, c)
	}
	if err != nil {
		s.auditor.failed(ctx, "finish", err, ev)
	}
}

type auditSlugKey struct{}

// ContextWithAuditSlug tells a virtual scope's events which workspace they
// belong to (a sweep runs per workspace).
func ContextWithAuditSlug(ctx context.Context, slug string) context.Context {
	return context.WithValue(ctx, auditSlugKey{}, slug)
}

func auditSlugFromContext(ctx context.Context) string {
	s, _ := ctx.Value(auditSlugKey{}).(string)
	return s
}

// AuditResourceForPath is the resource a repository file defines: a
// pipeline, transformation or workflow by its file slug, else the file
// itself ("<repo>:<path>").
func AuditResourceForPath(repo, path string) (kind, name string) {
	switch repo {
	case pipelinesRepo:
		if n, ok := definitionStem(path, "pipelines/", ".credentials.age", ".yaml"); ok {
			return "pipeline", n
		}
	case transformationsRepo:
		if n, ok := definitionStem(path, transformationsDir, ".yaml"); ok {
			return "transformation", n
		}
		if n, ok := definitionStem(path, workflowsDir, ".yaml"); ok {
			return "workflow", n
		}
	}
	return "repo_file", repo + ":" + path
}

// definitionStem is the name of a definition file directly in dir with one
// of exts.
func definitionStem(path, dir string, exts ...string) (string, bool) {
	rest, ok := strings.CutPrefix(path, dir)
	if !ok || strings.Contains(rest, "/") {
		return "", false
	}
	for _, ext := range exts {
		if n, ok := strings.CutSuffix(rest, ext); ok && n != "" {
			return n, true
		}
	}
	return "", false
}

// sanitizeAuditText makes a value safe to store and to show: valid UTF-8, no
// NUL or other control characters (Postgres refuses NUL in text and JSON),
// at most max bytes.
func sanitizeAuditText(s string, max int) string {
	if s == "" {
		return ""
	}
	s = strings.ToValidUTF8(s, "�")
	s = strings.Map(func(r rune) rune {
		// Control characters, and the invisible ones that reorder or break
		// what a reader sees (bidi overrides, line and paragraph
		// separators, zero-width marks).
		if unicode.IsControl(r) || unicode.In(r, unicode.Cf, unicode.Zl, unicode.Zp) {
			return -1
		}
		return r
	}, s)
	if len(s) > max {
		cut := max
		for cut > 0 && !utf8.RuneStart(s[cut]) {
			cut--
		}
		s = s[:cut]
	}
	return s
}

func sanitizeAuditEvent(ev *AuditEvent) {
	for _, p := range []*string{
		&ev.Actor.ID, &ev.Actor.Label, &ev.Actor.CredentialID, &ev.Actor.CredentialLabel,
		&ev.Actor.UserAgent, &ev.Actor.CorrelationID, &ev.ResourceName, &ev.ResourceUID,
		&ev.Action, &ev.Procedure, &ev.VersionBefore, &ev.VersionAfter, &ev.CustomerSlug,
	} {
		*p = sanitizeAuditText(*p, auditTextMax)
	}
	ev.Commits = sanitizeAuditList(ev.Commits)
	sanitizeAuditDetail(&ev.Detail)
}

func sanitizeCompletion(c *AuditCompletion) {
	for _, p := range []*string{&c.ResourceName, &c.ResourceUID, &c.VersionBefore, &c.VersionAfter, &c.ErrorCode} {
		*p = sanitizeAuditText(*p, auditTextMax)
	}
	c.Commits = sanitizeAuditList(c.Commits)
	sanitizeAuditDetail(&c.Detail)
}

func sanitizeAuditList(in []string) []string {
	out := make([]string, 0, len(in))
	for _, s := range in {
		if s = sanitizeAuditText(s, 100); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// sanitizeAuditDetail cleans every string and bounds the whole: lists are
// cut from the end until the encoding fits auditDetailMax.
func sanitizeAuditDetail(d *AuditDetail) {
	d.Fields = sanitizeAuditList(d.Fields)
	d.Scopes = sanitizeAuditList(d.Scopes)
	for i := range d.Secrets {
		d.Secrets[i].Field = sanitizeAuditText(d.Secrets[i].Field, 100)
		d.Secrets[i].Fingerprint = sanitizeAuditText(d.Secrets[i].Fingerprint, 64)
	}
	for i := range d.Files {
		f := &d.Files[i]
		f.Repo = sanitizeAuditText(f.Repo, 100)
		f.Path = sanitizeAuditText(f.Path, 400)
		f.Branch = sanitizeAuditText(f.Branch, 100)
		f.BlobBefore = sanitizeAuditText(f.BlobBefore, 100)
		f.BlobAfter = sanitizeAuditText(f.BlobAfter, 100)
		f.Commit = sanitizeAuditText(f.Commit, 100)
	}
	if d.SQL != nil {
		d.SQL.Kind = sanitizeAuditText(d.SQL.Kind, 40)
	}
	for _, p := range []*string{&d.RunID, &d.MintedBy, &d.ExpiresAt, &d.ClaimedAuthor, &d.Pusher, &d.PusherSource, &d.ErrorField, &d.Tool} {
		*p = sanitizeAuditText(*p, auditTextMax)
	}
	fitAuditDetail(d)
}

// fitAuditDetail cuts the detail's lists, files first, until it fits its
// bound, and marks it truncated.
func fitAuditDetail(d *AuditDetail) {
	for {
		raw, err := json.Marshal(d)
		if err != nil || len(raw) <= auditDetailMax {
			return
		}
		d.Truncated = true
		switch {
		case len(d.Files) > 0:
			d.Files = d.Files[:len(d.Files)-1]
		case len(d.Fields) > 0:
			d.Fields = d.Fields[:len(d.Fields)-1]
		case len(d.Secrets) > 0:
			d.Secrets = d.Secrets[:len(d.Secrets)-1]
		case len(d.Scopes) > 0:
			d.Scopes = d.Scopes[:len(d.Scopes)-1]
		default:
			return
		}
	}
}
