package workspace

import (
	"context"
	"crypto/sha1" //nolint:gosec // git's object id, not a security boundary
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/fairtier/workspace-api/core"
)

// The dashboard status check: after a save to the workspace's "rill" repo,
// ask the workspace's own Rill whether it loaded the file, and report Rill's
// real error when it did not. See docs/dashboards.md.
//
// Everything here talks to processes on the same machine — Rill, its
// project's snapshot sidecar and Gitea. Nothing reaches a FairTier service.

// RillResourceName names a Rill resource, e.g. {"rill.runtime.v1.MetricsView",
// "orders"}.
type RillResourceName struct {
	Kind string
	Name string
}

// RillReconcileStatus is a resource's place in Rill's reconcile loop.
type RillReconcileStatus int

const (
	RillReconcileUnknown RillReconcileStatus = iota
	RillReconcileIdle
	RillReconcilePending
	RillReconcileRunning
)

// RillResource is one resource in Rill's catalog. Paths are repo-relative
// (no leading slash).
type RillResource struct {
	Name              RillResourceName
	Refs              []RillResourceName
	Paths             []string
	Status            RillReconcileStatus
	Version           int64
	ReconcileError    string
	ReconcileWarnings []string
}

// RillParseError is one entry of Rill's project parser state. Line is 1-based,
// 0 when Rill gives none.
type RillParseError struct {
	Path    string
	Line    int
	Message string
	Warning bool
}

// RillProjectState is one observation of a Rill instance: its project
// parser and every other resource.
type RillProjectState struct {
	// Initializing is true while Rill is still loading the project after a
	// start; nothing it reports is final yet.
	Initializing bool
	// ParserUpdatedOn is the project parser's meta.stateUpdatedOn, which
	// moves on every reparse — the watcher's "I read the files" signal.
	ParserUpdatedOn time.Time
	ParseErrors     []RillParseError
	// Resources excludes the project parser itself (it stays RUNNING for as
	// long as Rill watches the project).
	Resources []RillResource
}

// RillFile is a file as Rill's project directory holds it.
type RillFile struct {
	Blob string
	// UpdatedOn is the file's mtime on Rill's disk.
	UpdatedOn time.Time
}

// ErrRillFileMissing means the file is not in Rill's project directory.
var ErrRillFileMissing = errors.New("file is not in Rill's project directory")

// RillRuntime is the port to one Rill instance's runtime API (rillruntime
// package). Paths are repo-relative.
type RillRuntime interface {
	// GetFile returns the file as on Rill's disk, or ErrRillFileMissing.
	GetFile(ctx context.Context, path string) (RillFile, error)
	// ProjectState lists every resource, the project parser included.
	ProjectState(ctx context.Context) (RillProjectState, error)
}

// ProjectSyncStatus is the Rill project's snapshot sidecar's view of its git
// clone (GET /debug/sync-status). State is one of in-sync, dirty, ahead,
// behind, diverged, unborn.
type ProjectSyncStatus struct {
	State      string
	Head       string
	RemoteHead string
	LastError  string
}

// ProjectSyncStatusReader reads a snapshot sidecar's sync status.
type ProjectSyncStatusReader interface {
	SyncStatus(ctx context.Context, baseURL, token string) (ProjectSyncStatus, error)
}

// RepoBlobReader reads a repo file's current blob sha (BoxRepoService).
type RepoBlobReader interface {
	GetFile(ctx context.Context, callerID core.UserID, repo, path string) (content, sha string, err error)
}

// ChangeState is what Rill did with a file; the values mirror dashboard.v1.
type ChangeState int

const (
	ChangeUnspecified ChangeState = iota
	ChangeLoaded
	ChangeRejected
	ChangePendingSync
	ChangeBlocked
	ChangeReconciling
	ChangeSuperseded
	ChangeNotLoaded
	ChangeUnavailable
)

// Final reports whether the state will not change without a new commit.
func (s ChangeState) Final() bool {
	switch s {
	case ChangeLoaded, ChangeRejected, ChangeSuperseded, ChangeNotLoaded:
		return true
	default:
		return false
	}
}

// changeStateOrder is the precedence for a change set's overall state.
var changeStateOrder = []ChangeState{
	ChangeRejected, ChangeBlocked, ChangeUnavailable, ChangePendingSync,
	ChangeReconciling, ChangeSuperseded, ChangeNotLoaded, ChangeLoaded,
}

// DashboardTarget is which Rill instance is asked.
type DashboardTarget int

const (
	DashboardTargetEditor DashboardTarget = iota
	DashboardTargetViewer
)

// ChangedFile is one file a commit wrote, with its new blob sha.
type ChangedFile struct {
	Path string
	SHA  string
}

// ChangeRequest is a GetChangeStatus question.
type ChangeRequest struct {
	CommitSHA string
	Files     []ChangedFile
	Target    DashboardTarget
	Wait      time.Duration
}

// ChangeProblem is one message from Rill, as Rill wrote it.
type ChangeProblem struct {
	Path         string
	Line         int
	Message      string
	ResourceKind string
	ResourceName string
	Warning      bool
	// PreExisting: a dependent's error it already had before the save.
	PreExisting bool
}

// AffectedResource is a resource a change touched.
type AffectedResource struct {
	Name  RillResourceName
	Path  string
	State ChangeState
	// Own is true when the resource comes from the asked file itself.
	Own bool
	// PreExisting: REJECTED with the error it already had before the save.
	PreExisting bool
}

// FileChangeStatus is what Rill did with one file.
type FileChangeStatus struct {
	Path     string
	SHA      string
	State    ChangeState
	Problems []ChangeProblem
	Affected []AffectedResource
	Detail   string
	// UnavailableReason says why, when State is ChangeUnavailable.
	UnavailableReason UnavailableReason
}

// UnavailableReason says why Rill could not be asked; mirrors dashboard.v1.
type UnavailableReason int

const (
	UnavailableUnspecified UnavailableReason = iota
	UnavailableNotConfigured
	UnavailableUnreachable
	UnavailableStarting
	UnavailableBusy
)

// ChangeStatus answers a ChangeRequest.
type ChangeStatus struct {
	State ChangeState
	Files []FileChangeStatus
}

// ErrDashboardTargetUnsupported: the viewer instance is not asked yet.
var ErrDashboardTargetUnsupported = errors.New("only the editing Rill instance can be asked so far")

// Limits and timings of the status check.
const (
	maxChangeFiles = 50
	// MaxChangeWait caps one long-poll.
	MaxChangeWait = 25 * time.Second
	// Poll every fastPoll for the first fastPhase, then every slowPoll.
	fastPoll  = 500 * time.Millisecond
	fastPhase = 5 * time.Second
	slowPoll  = time.Second
	// settleGap is how far apart the two observations that call a change
	// finished must be.
	settleGap = time.Second
	// parseGrace: a file Rill's watcher has not reparsed this long after its
	// mtime is one Rill does not parse (ignored path, support file). The
	// watcher flushes after 250 ms.
	parseGrace = 2 * time.Second
	// priorLookupTimeout bounds the pre-write lookup so a slow Rill never
	// slows a save.
	priorLookupTimeout = 1500 * time.Millisecond
	// maxConcurrentChecks bounds the status checks running at once; each
	// polls Rill every 500 ms.
	maxConcurrentChecks = 4
	// callMargin is how long past its wait a check may take for the calls of
	// its last observation.
	callMargin = 3 * time.Second
	priorCap   = 256
	priorTTL   = time.Hour
)

// rillRepo is the repo whose files Rill loads.
const rillRepo = "rill"

// rillYAML is the project file. While it does not parse, Rill skips every
// reparse and keeps the resources it had, so its parse error is every file's.
const rillYAML = "rill.yaml"

// DashboardService answers whether Rill loaded a change to the rill repo.
type DashboardService struct {
	Workspaces Resolver
	// Repo reads a file's current blob sha, to tell a lagging Rill from a
	// change that has been superseded.
	Repo RepoBlobReader
	// EditorURL is the editing Rill instance's runtime API base URL
	// (WORKSPACE_RILL_RUNTIME_URL). Empty: every answer is UNAVAILABLE.
	EditorURL string
	// NewRuntime builds the Rill adapter for a base URL.
	NewRuntime func(baseURL string) RillRuntime
	// Snapshots and SyncStatus read the Rill project's snapshot sidecar, to
	// say why a commit has not reached Rill. Optional.
	Snapshots  BoxSnapshotCredentialStore
	SyncStatus ProjectSyncStatusReader
	// Now and Sleep default to the real clock (tests inject a fake one).
	Now    func() time.Time
	Sleep  func(ctx context.Context, d time.Duration) error
	Logger *slog.Logger

	priorMu sync.Mutex
	prior   map[priorKey]priorEntry
	// pending holds the pre-write lookups still running, by path; closed
	// when the lookup's result is recorded (or given up).
	pending map[string]chan struct{}

	slotsOnce sync.Once
	slots     chan struct{}
}

type priorKey struct{ path, sha string }

// priorEntry is the project as it was just before a save: the resources the
// file defined, and every resource's reconcile error then.
type priorEntry struct {
	names  []RillResourceName
	errors map[RillResourceName]string
	// parserAt is the parser's stateUpdatedOn when the record was taken: at
	// or after the saved file landed in Rill, the record may already show
	// the save's own errors, so it is not used to excuse any.
	parserAt time.Time
	// chained: errors were narrowed by an earlier record of the same path
	// (see rememberPrior), whose own timing cannot be checked any more.
	chained bool
	// late: a check found this record (or one it was chained from) taken
	// after Rill had read the save; it excuses nothing, nor do its successors.
	late bool
	at   time.Time
}

var _ RepoWriteObserver = (*DashboardService)(nil)

func (s *DashboardService) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *DashboardService) sleep(ctx context.Context, d time.Duration) error {
	if s.Sleep != nil {
		return s.Sleep(ctx, d)
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (s *DashboardService) logger() *slog.Logger {
	if s.Logger != nil {
		return s.Logger
	}
	return slog.Default()
}

// BeforeRepoWrite records which Rill resources a rill-repo file defines just
// before it is overwritten (RepoWriteObserver). The lookup runs beside the
// commit, so a slow or absent Rill never delays a save: the commit only
// reaches Rill's disk seconds later, when its clone pulls, so a lookup that
// overlaps the commit still sees the state before it. A status check for the
// path waits briefly for a lookup still under way (priorRecord).
func (s *DashboardService) BeforeRepoWrite(ctx context.Context, repo, path string) func(string) {
	if repo != rillRepo || s.EditorURL == "" || s.NewRuntime == nil {
		return nil
	}
	recorded := make(chan struct{})
	s.priorMu.Lock()
	if s.pending == nil {
		s.pending = make(map[string]chan struct{})
	}
	s.pending[path] = recorded
	s.priorMu.Unlock()

	type result struct {
		entry priorEntry
		err   error
	}
	looked := make(chan result, 1)
	lookupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), priorLookupTimeout)
	rt := s.NewRuntime(s.EditorURL)
	go func() {
		defer cancel()
		st, err := rt.ProjectState(lookupCtx)
		if err == nil && st.Initializing {
			err = errors.New("rill is initializing")
		}
		looked <- result{priorFrom(&st, path), err}
	}()
	return func(newSHA string) {
		go func() {
			r := <-looked
			switch {
			case r.err != nil:
				s.logger().Debug("dashboard status: could not record the resources before a write", "path", path, "error", r.err)
			case newSHA != "":
				s.rememberPrior(path, newSHA, r.entry)
			}
			s.priorMu.Lock()
			if s.pending[path] == recorded {
				delete(s.pending, path)
			}
			s.priorMu.Unlock()
			close(recorded)
		}()
	}
}

// priorFrom keeps what a later check needs from the state before a save.
func priorFrom(st *RillProjectState, path string) priorEntry {
	e := priorEntry{errors: make(map[RillResourceName]string), parserAt: st.ParserUpdatedOn}
	for _, r := range st.Resources {
		if slices.Contains(r.Paths, path) {
			e.names = append(e.names, r.Name)
		}
		if r.ReconcileError != "" {
			e.errors[r.Name] = r.ReconcileError
		}
	}
	return e
}

func (s *DashboardService) rememberPrior(path, sha string, e priorEntry) {
	s.priorMu.Lock()
	defer s.priorMu.Unlock()
	now := s.now()
	if s.prior == nil {
		s.prior = make(map[priorKey]priorEntry)
	}
	for k, e := range s.prior {
		if now.Sub(e.at) > priorTTL {
			delete(s.prior, k)
		}
	}
	for len(s.prior) >= priorCap {
		var oldest priorKey
		var oldestAt time.Time
		for k, e := range s.prior {
			if oldestAt.IsZero() || e.at.Before(oldestAt) {
				oldest, oldestAt = k, e.at
			}
		}
		delete(s.prior, oldest)
	}
	// A run of saves to one path is judged against the state before the
	// first: an error the previous save caused is in this record too, and
	// must not be excused as already there. So keep only errors that both
	// records have.
	if last, ok := s.lastPrior(path); ok {
		e.errors, e.chained, e.late = commonErrors(e.errors, last.errors), true, last.late
	}
	e.at = now
	s.prior[priorKey{path, sha}] = e
}

func commonErrors(a, b map[RillResourceName]string) map[RillResourceName]string {
	kept := make(map[RillResourceName]string)
	for n, msg := range a {
		if b[n] == msg {
			kept[n] = msg
		}
	}
	return kept
}

// lastPrior is the newest live record for path; the caller holds priorMu.
func (s *DashboardService) lastPrior(path string) (priorEntry, bool) {
	var last priorEntry
	found := false
	for k, e := range s.prior {
		if k.path == path && (!found || e.at.After(last.at)) {
			last, found = e, true
		}
	}
	return last, found
}

// priorRecord returns the project as it was before the save that produced
// sha, waiting (bounded) for a pre-write lookup of the path still under way;
// ok is false when there is none (an API restart, a failed lookup, a write
// made elsewhere).
func (s *DashboardService) priorRecord(ctx context.Context, path, sha string) (priorEntry, bool) {
	s.priorMu.Lock()
	pending := s.pending[path]
	s.priorMu.Unlock()
	if pending != nil {
		t := time.NewTimer(priorLookupTimeout)
		select {
		case <-pending:
		case <-t.C:
		case <-ctx.Done():
		}
		t.Stop()
	}
	s.priorMu.Lock()
	defer s.priorMu.Unlock()
	e, ok := s.prior[priorKey{path, sha}]
	if !ok || s.now().Sub(e.at) > priorTTL {
		return priorEntry{}, false
	}
	return e, true
}

// acquire takes one of the concurrent-check slots.
func (s *DashboardService) acquire(ctx context.Context) (release func(), err error) {
	s.slotsOnce.Do(func() { s.slots = make(chan struct{}, maxConcurrentChecks) })
	select {
	case s.slots <- struct{}{}:
		return func() { <-s.slots }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// GetChangeStatus reports what Rill did with each file of a change set,
// long-polling up to req.Wait (capped at MaxChangeWait) for final states.
func (s *DashboardService) GetChangeStatus(ctx context.Context, callerID core.UserID, req ChangeRequest) (*ChangeStatus, error) {
	c, err := s.newCheck(ctx, callerID, req)
	if err != nil {
		return nil, err
	}
	wait := min(max(req.Wait, 0), MaxChangeWait)
	// The cap holds for the calls and for waiting on a slot too, not only
	// between observations.
	ctx, cancel := context.WithTimeout(ctx, wait+settleGap+fastPoll+callMargin)
	defer cancel()
	release, err := s.acquire(ctx)
	if err != nil {
		return c.unavailable(UnavailableBusy, "Too many status checks are running; try again shortly."), nil
	}
	defer release()
	return c.run(ctx, wait), nil
}

func (s *DashboardService) newCheck(ctx context.Context, callerID core.UserID, req ChangeRequest) (*changeCheck, error) {
	if err := validateChangeRequest(req); err != nil {
		return nil, err
	}
	if req.Target == DashboardTargetViewer {
		return nil, ErrDashboardTargetUnsupported
	}
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get workspace: %w", err)
	}
	if !ws.OnVM || !ws.RillEnabled {
		return nil, ErrBoxRepoUnavailable
	}
	c := &changeCheck{svc: s, ws: ws, callerID: callerID, req: req, obs: make([]*settleObs, len(req.Files))}
	if s.EditorURL != "" && s.NewRuntime != nil {
		c.rt = s.NewRuntime(s.EditorURL)
	}
	return c, nil
}

// run polls until every file is final or the wait is over. Past the
// deadline it still finishes a confirmation already under way: that is one
// more observation a second later, and without it a wait of 0 could never
// report a finished change.
func (c *changeCheck) run(ctx context.Context, wait time.Duration) *ChangeStatus {
	start := c.svc.now()
	deadline := start.Add(wait)
	var last *ChangeStatus
	for {
		status, confirming := c.observe(ctx)
		if ctx.Err() != nil && last != nil {
			// Cut off mid-observation: the previous one is the answer.
			return last
		}
		last = status
		now := c.svc.now()
		if c.done(ctx, status, now, deadline, confirming) {
			return status
		}
		if err := c.svc.sleep(ctx, pollInterval(now.Sub(start), deadline.Sub(now), confirming)); err != nil {
			return status // a cancelled wait answers with what it has
		}
	}
}

// done reports whether to answer now: every file final, the call ended, no
// Rill to ask, or past the deadline with no confirmation under way (or one
// that has had its gap).
func (c *changeCheck) done(ctx context.Context, status *ChangeStatus, now, deadline time.Time, confirming bool) bool {
	overdue := !now.Before(deadline) && (!confirming || now.Sub(deadline) > settleGap+fastPoll)
	return status.allFinal() || ctx.Err() != nil || c.rt == nil || overdue
}

// pollInterval is fastPoll for the first fastPhase and slowPoll after, cut
// short to land on the deadline unless a confirmation needs the full gap.
func pollInterval(elapsed, left time.Duration, confirming bool) time.Duration {
	interval := fastPoll
	if elapsed >= fastPhase {
		interval = slowPoll
	}
	if left > 0 && left < interval && !confirming {
		interval = left
	}
	return interval
}

func (st *ChangeStatus) allFinal() bool {
	for _, f := range st.Files {
		if !f.State.Final() {
			return false
		}
	}
	return true
}

func validateChangeRequest(req ChangeRequest) error {
	if len(req.Files) == 0 {
		return &ErrInvalidSourceConfig{Field: "files", Msg: "at least one file is required"}
	}
	if len(req.Files) > maxChangeFiles {
		return &ErrInvalidSourceConfig{Field: "files", Msg: fmt.Sprintf("at most %d files per request", maxChangeFiles)}
	}
	if req.CommitSHA != "" && !isFullObjectID(req.CommitSHA) {
		return &ErrInvalidSourceConfig{Field: "commit_sha", Msg: "commit_sha must be a full hex object id"}
	}
	for _, f := range req.Files {
		if err := validateRepoPath(f.Path); err != nil {
			return err
		}
		if !isFullObjectID(f.SHA) {
			return &ErrInvalidSourceConfig{Field: "files.sha", Msg: fmt.Sprintf("sha of %s must be a full hex blob id", f.Path)}
		}
	}
	return nil
}

// isFullObjectID accepts a full SHA-1 or SHA-256 git object id.
func isFullObjectID(s string) bool {
	return (len(s) == 40 || len(s) == 64) && isCommitSHA(s)
}

// gitBlobID is git's object id of a blob with this content, in the hash the
// given id uses (SHA-1 for 40 hex characters, SHA-256 for 64).
func gitBlobID(content, like string) string {
	h := sha1.New() //nolint:gosec // git's object id
	if len(like) == 64 {
		h = sha256.New()
	}
	fmt.Fprintf(h, "blob %d\x00", len(content))
	h.Write([]byte(content))
	return hex.EncodeToString(h.Sum(nil))
}

// changeCheck is one GetChangeStatus call's state across its polls.
type changeCheck struct {
	svc      *DashboardService
	ws       *Workspace
	callerID core.UserID
	req      ChangeRequest
	rt       RillRuntime
	obs      []*settleObs
	// sync is the sidecar's status, read at most once per observation.
	sync     *ProjectSyncStatus
	syncRead bool
}

// settleObs is the observation a later one is compared with to call a
// change settled: the affected resources' versions, all idle.
type settleObs struct {
	at       time.Time
	versions map[RillResourceName]int64
}

// Details shared by several states.
const (
	detailNotConfigured = "This workspace has no dashboard engine address configured, so the save could not be checked."
	detailUnreachable   = "Rill could not be reached, so the save could not be checked."
	detailStarting      = "Rill is starting and loading the project."
	detailFinishing     = "Rill is finishing the load."
)

// observe takes one observation of every file. confirming is true when some
// file looked finished and needs the second observation to say so.
func (c *changeCheck) observe(ctx context.Context) (*ChangeStatus, bool) {
	if c.rt == nil {
		return c.unavailable(UnavailableNotConfigured, detailNotConfigured), false
	}
	state, err := c.rt.ProjectState(ctx)
	if err != nil {
		c.svc.logger().Debug("dashboard status: Rill unreachable", "error", err)
		return c.unavailable(UnavailableUnreachable, detailUnreachable), false
	}
	if state.Initializing {
		return c.unavailable(UnavailableStarting, detailStarting), false
	}
	c.sync, c.syncRead = nil, false
	p := newProject(&state)
	files := make([]FileChangeStatus, len(c.req.Files))
	confirming := false
	for i, f := range c.req.Files {
		var conf bool
		files[i], conf = c.observeFile(ctx, i, f, p)
		confirming = confirming || conf
	}
	return overall(files), confirming
}

// unavailable answers every file UNAVAILABLE for one reason.
func (c *changeCheck) unavailable(reason UnavailableReason, detail string) *ChangeStatus {
	files := make([]FileChangeStatus, len(c.req.Files))
	for i, f := range c.req.Files {
		files[i] = FileChangeStatus{Path: f.Path, SHA: f.SHA, State: ChangeUnavailable, Detail: detail, UnavailableReason: reason}
	}
	return overall(files)
}

func overall(files []FileChangeStatus) *ChangeStatus {
	st := &ChangeStatus{Files: files}
	for _, s := range changeStateOrder {
		if slices.ContainsFunc(files, func(f FileChangeStatus) bool { return f.State == s }) {
			st.State = s
			break
		}
	}
	return st
}

// project is one observation of Rill, indexed by resource name.
type project struct {
	*RillProjectState
	byName map[RillResourceName]*RillResource
}

func newProject(st *RillProjectState) *project {
	p := &project{RillProjectState: st, byName: make(map[RillResourceName]*RillResource, len(st.Resources))}
	for i := range st.Resources {
		p.byName[st.Resources[i].Name] = &st.Resources[i]
	}
	return p
}

// allNames lists every resource.
func (p *project) allNames() []RillResourceName {
	out := make([]RillResourceName, 0, len(p.Resources))
	for _, r := range p.Resources {
		out = append(out, r.Name)
	}
	return out
}

// definedBy lists the resources that come from a file now.
func (p *project) definedBy(path string) []RillResourceName {
	var out []RillResourceName
	for _, r := range p.Resources {
		if slices.Contains(r.Paths, path) {
			out = append(out, r.Name)
		}
	}
	return out
}

func (c *changeCheck) observeFile(ctx context.Context, i int, f ChangedFile, p *project) (FileChangeStatus, bool) {
	out := FileChangeStatus{Path: f.Path, SHA: f.SHA}

	// 1. Synced: Rill's file is the committed blob.
	file, synced := c.synced(ctx, f, &out)
	if !synced {
		c.obs[i] = nil
		return out, false
	}

	// The affected resources: the file's resources now, those it defined
	// before the save (a parse error deletes them), and everything depending
	// on either. rill.yaml configures the whole project, so it affects all.
	current := p.definedBy(f.Path)
	prior, hasPrior := c.svc.usablePrior(ctx, f, file.UpdatedOn)
	seeds := append(slices.Clone(current), prior.names...)
	if f.Path == rillYAML {
		seeds = p.allNames()
	}

	// 2. Parsed: the parser ran after the file landed. A file that defines
	// nothing, before or now, may be one Rill never parses (an ignored path,
	// a support file): after parseGrace it is taken as read. A file Rill does
	// parse is waited for, however long the parser lags.
	if p.ParserUpdatedOn.Before(file.UpdatedOn) &&
		(len(seeds) > 0 || f.Path == rillYAML || c.svc.now().Sub(file.UpdatedOn) < parseGrace) {
		c.obs[i] = nil
		out.State = ChangeReconciling
		out.Detail = "Rill is reading the file."
		return out, false
	}

	// 3. Settled.
	affected := withDependents(seeds, p.Resources)
	own := ownSet(f.Path, seeds)
	out.Affected = affectedList(affected, p.byName, f.Path, own)
	if confirming, settled := c.settle(i, affected, p, &out); !settled {
		return out, confirming
	}

	// 4. Verdict.
	j := &judgement{path: f.Path, definesNow: len(current) > 0, prior: prior, hasPrior: hasPrior, own: own}
	j.verdict(affected, p, &out)
	return out, false
}

// synced checks that Rill's copy of the file is the committed blob, and when
// it is not, says why.
func (c *changeCheck) synced(ctx context.Context, f ChangedFile, out *FileChangeStatus) (RillFile, bool) {
	file, err := c.rt.GetFile(ctx, f.Path)
	switch {
	case errors.Is(err, ErrRillFileMissing), err == nil && gitBlobID(file.Blob, f.SHA) != f.SHA:
		if !c.superseded(ctx, f, out) {
			c.pendingSync(ctx, out)
		}
		return file, false
	case err != nil:
		out.State = ChangeUnavailable
		out.Detail = detailUnreachable
		out.UnavailableReason = UnavailableUnreachable
		return file, false
	}
	return file, true
}

// settle requires the affected resources to be idle and unchanged across two
// observations at least settleGap apart. confirming is true while waiting
// for the second one.
func (c *changeCheck) settle(i int, affected []RillResourceName, p *project, out *FileChangeStatus) (confirming, settled bool) {
	versions := make(map[RillResourceName]int64, len(affected))
	busy := 0
	for _, n := range affected {
		if r, ok := p.byName[n]; ok {
			versions[n] = r.Version
			if r.Status != RillReconcileIdle {
				busy++
			}
		}
	}
	out.State = ChangeReconciling
	out.Detail = detailFinishing
	if busy > 0 {
		c.obs[i] = nil
		out.Detail = fmt.Sprintf("Rill is still loading %d of the resources this file affects; a model refresh can take minutes.", busy)
		return false, false
	}
	now := c.svc.now()
	prev := c.obs[i]
	if prev == nil || !maps.Equal(prev.versions, versions) {
		c.obs[i] = &settleObs{at: now, versions: versions}
		return true, false
	}
	if now.Sub(prev.at) < settleGap {
		return true, false
	}
	out.Detail = ""
	return false, true
}

// usablePrior is the record from before the save, if there is one that can
// tell old errors from new: one taken after Rill had already read the saved
// file (landed) may show the save's own errors, so it proves nothing.
func (s *DashboardService) usablePrior(ctx context.Context, f ChangedFile, landed time.Time) (priorEntry, bool) {
	prior, ok := s.priorRecord(ctx, f.Path, f.SHA)
	if ok && !prior.late && !prior.chained && !prior.parserAt.Before(landed) {
		s.markLate(f.Path, f.SHA)
		prior.late = true
	}
	if ok && prior.late {
		return priorEntry{names: prior.names}, false
	}
	return prior, ok
}

// markLate flags a record so that later records chained from it excuse
// nothing either.
func (s *DashboardService) markLate(path, sha string) {
	s.priorMu.Lock()
	defer s.priorMu.Unlock()
	if e, ok := s.prior[priorKey{path, sha}]; ok {
		e.late = true
		s.prior[priorKey{path, sha}] = e
	}
}

// ownSet marks the file's resources; rill.yaml owns none (it affects all).
func ownSet(path string, seeds []RillResourceName) map[RillResourceName]bool {
	own := make(map[RillResourceName]bool)
	if path != rillYAML {
		for _, n := range seeds {
			own[n] = true
		}
	}
	return own
}

// judgement is what a file's verdict is judged against: which resources are
// its own (now or before the save), and the project before the save.
type judgement struct {
	path       string
	definesNow bool
	own        map[RillResourceName]bool
	prior      priorEntry
	hasPrior   bool
}

// verdict sets the final state from parse errors for the file and reconcile
// errors on the affected resources, which it lists as problems: parse errors
// first, then the resources in the order affected names them (the file's own
// before their dependents). A dependent's error counts only when the save
// caused it: one it already had, word for word, before the save is reported
// as pre-existing. Without a record from before the save, dependents' errors
// cannot be told apart, so they do not reject and the detail says so.
func (j *judgement) verdict(affected []RillResourceName, p *project, out *FileChangeStatus) {
	rejected := parseProblems(j.path, p, out)
	caused, unknown := j.reconcileProblems(affected, p, out)
	rejected = rejected || caused
	switch {
	case rejected:
		out.State = ChangeRejected
	case !j.definesNow && !slices.ContainsFunc(out.Problems, func(p ChangeProblem) bool { return !p.PreExisting }) && j.path != rillYAML:
		out.State = ChangeNotLoaded
		out.Detail = "Rill has the file but loads nothing from it (an ignored path, or a file Rill does not read on its own)."
	default:
		out.State = ChangeLoaded
	}
	if unknown > 0 {
		what := fmt.Sprintf("%d resources depending on this file have errors", unknown)
		if unknown == 1 {
			what = "A resource depending on this file has an error"
		}
		out.Detail = what + ", and there is no usable record from before this save " +
			"(the workspace API restarted, or Rill could not be asked in time), so whether this save caused it is unknown."
	}
}

// parseProblems adds the file's parse errors, and rill.yaml's errors for any
// file (Rill v0.92.2 skips every reparse while rill.yaml does not parse, so
// the resources it reports are stale); true if one is not a warning.
func parseProblems(path string, p *project, out *FileChangeStatus) bool {
	rejected := false
	for _, pe := range p.ParseErrors {
		if pe.Path == path || (pe.Path == rillYAML && !pe.Warning) {
			out.Problems = append(out.Problems, ChangeProblem{Path: pe.Path, Line: pe.Line, Message: pe.Message, Warning: pe.Warning})
			rejected = rejected || !pe.Warning
		}
	}
	return rejected
}

// reconcileProblems adds the affected resources' reconcile errors and
// warnings. caused is true if an error counts against the file; unknown
// counts dependents' errors with no record to judge them by.
func (j *judgement) reconcileProblems(affected []RillResourceName, p *project, out *FileChangeStatus) (caused bool, unknown int) {
	pre := make(map[RillResourceName]bool)
	for _, n := range affected {
		r, ok := p.byName[n]
		if !ok {
			continue
		}
		rp := firstPath(r, j.path)
		if r.ReconcileError != "" {
			prob := ChangeProblem{Path: rp, Message: r.ReconcileError, ResourceKind: n.Kind, ResourceName: n.Name}
			switch {
			case j.own[n]:
				caused = true
			case !j.hasPrior:
				unknown++
			case j.prior.errors[n] == r.ReconcileError:
				prob.PreExisting = true
				pre[n] = true
			default:
				caused = true
			}
			out.Problems = append(out.Problems, prob)
		}
		for _, w := range r.ReconcileWarnings {
			out.Problems = append(out.Problems, ChangeProblem{Path: rp, Message: w, ResourceKind: n.Kind, ResourceName: n.Name, Warning: true})
		}
	}
	for i := range out.Affected {
		out.Affected[i].PreExisting = pre[out.Affected[i].Name]
	}
	return caused, unknown
}

// superseded reports whether the file has changed in the repo since this save.
func (c *changeCheck) superseded(ctx context.Context, f ChangedFile, out *FileChangeStatus) bool {
	if c.svc.Repo == nil {
		return false
	}
	_, cur, err := c.svc.Repo.GetFile(ctx, c.callerID, rillRepo, f.Path)
	switch {
	case errors.Is(err, ErrRepoFileNotFound):
		out.Detail = "The file has been deleted from the repository since this save."
	case err == nil && cur != f.SHA:
		out.Detail = "The file has changed in the repository since this save."
	default:
		return false
	}
	out.State = ChangeSuperseded
	return true
}

// blockedDetail explains the snapshot sidecar's states that stop it pulling.
var blockedDetail = map[string]string{
	"dirty":    "Rill has unsaved edits of its own (made in Rill's editor), so it takes no new saves until they are committed.",
	"ahead":    "Rill has edits of its own (made in Rill's editor) that are committed but not yet pushed to the repository, so it takes no new saves until they are.",
	"diverged": "Rill's copy of the project has diverged from the repository; it takes no new saves until that is resolved.",
}

// pendingSync reports a save Rill has not pulled yet, BLOCKED when the Rill
// project's snapshot sidecar says it cannot.
func (c *changeCheck) pendingSync(ctx context.Context, out *FileChangeStatus) {
	out.State = ChangePendingSync
	out.Detail = "Rill has not picked up this save yet."
	st, ok := c.syncStatus(ctx)
	if !ok {
		return
	}
	if d, blocked := blockedDetail[st.State]; blocked {
		out.State = ChangeBlocked
		out.Detail = d
		return
	}
	if c.req.CommitSHA != "" && st.Head != "" && st.Head != c.req.CommitSHA {
		out.Detail = fmt.Sprintf("Rill has not picked up this save yet (its copy is at %s, the save is %s).", short(st.Head), short(c.req.CommitSHA))
	}
}

func (c *changeCheck) syncStatus(ctx context.Context) (ProjectSyncStatus, bool) {
	if c.syncRead {
		if c.sync == nil {
			return ProjectSyncStatus{}, false
		}
		return *c.sync, true
	}
	c.syncRead = true
	if c.svc.SyncStatus == nil || c.svc.Snapshots == nil {
		return ProjectSyncStatus{}, false
	}
	cred, err := c.svc.Snapshots.GetBoxSnapshotCredential(ctx, c.ws.Slug)
	if err != nil {
		return ProjectSyncStatus{}, false
	}
	st, err := c.svc.SyncStatus.SyncStatus(ctx, c.ws.BoxSnapshotURL(), cred.Token)
	if err != nil {
		c.svc.logger().Debug("dashboard status: snapshot sidecar unreachable", "error", err)
		return ProjectSyncStatus{}, false
	}
	c.sync = &st
	return st, true
}

func short(sha string) string {
	if len(sha) > 7 {
		return sha[:7]
	}
	return sha
}

// withDependents is seeds plus every resource that refers to one of them,
// transitively (a canvas refers to its components, a component to a metrics
// view). Seeds that no longer exist still pull in their dependents, which is
// how a resource a parse error deleted still names what it broke.
func withDependents(seeds []RillResourceName, all []RillResource) []RillResourceName {
	in := make(map[RillResourceName]bool)
	out := make([]RillResourceName, 0, len(seeds))
	for _, n := range seeds {
		if !in[n] {
			in[n] = true
			out = append(out, n)
		}
	}
	for changed := true; changed; {
		changed = false
		for _, r := range all {
			if !in[r.Name] && slices.ContainsFunc(r.Refs, func(ref RillResourceName) bool { return in[ref] }) {
				in[r.Name] = true
				out = append(out, r.Name)
				changed = true
			}
		}
	}
	return out
}

// affectedList reports each affected resource's state. One that no longer
// exists is reported NOT_LOADED at the asked path: it can only be a resource
// the file defined before the save.
// affectedList says how each affected resource stands; own marks the file's
// resources, now or before the save.
func affectedList(names []RillResourceName, byName map[RillResourceName]*RillResource, path string, own map[RillResourceName]bool) []AffectedResource {
	out := make([]AffectedResource, 0, len(names))
	for _, n := range names {
		r, ok := byName[n]
		if !ok {
			out = append(out, AffectedResource{Name: n, Path: path, State: ChangeNotLoaded, Own: true})
			continue
		}
		a := AffectedResource{Name: n, Path: firstPath(r, path), Own: own[n] || slices.Contains(r.Paths, path)}
		switch {
		case r.Status != RillReconcileIdle:
			a.State = ChangeReconciling
		case r.ReconcileError != "":
			a.State = ChangeRejected
		default:
			a.State = ChangeLoaded
		}
		out = append(out, a)
	}
	return out
}

func firstPath(r *RillResource, fallback string) string {
	if slices.Contains(r.Paths, fallback) {
		return fallback
	}
	if len(r.Paths) > 0 {
		return r.Paths[0]
	}
	return fallback
}

// String names a state as the API does, for logs and tests.
func (s ChangeState) String() string {
	names := [...]string{"UNSPECIFIED", "LOADED", "REJECTED", "PENDING_SYNC", "BLOCKED", "RECONCILING", "SUPERSEDED", "NOT_LOADED", "UNAVAILABLE"}
	if s >= 0 && int(s) < len(names) {
		return names[s]
	}
	return fmt.Sprintf("STATE(%d)", int(s))
}
