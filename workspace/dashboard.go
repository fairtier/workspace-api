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
	// ResourcesAt lists the resources that come from one file.
	ResourcesAt(ctx context.Context, path string) ([]RillResourceName, error)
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
}

// AffectedResource is a resource a change touched.
type AffectedResource struct {
	Name  RillResourceName
	Path  string
	State ChangeState
	// Own is true when the resource comes from the asked file itself.
	Own bool
}

// FileChangeStatus is what Rill did with one file.
type FileChangeStatus struct {
	Path     string
	SHA      string
	State    ChangeState
	Problems []ChangeProblem
	Affected []AffectedResource
	Detail   string
}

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
	priorCap           = 256
	priorTTL           = time.Hour
)

// rillRepo is the repo whose files Rill loads.
const rillRepo = "rill"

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
}

type priorKey struct{ path, sha string }

type priorEntry struct {
	names []RillResourceName
	at    time.Time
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
// before it is overwritten (RepoWriteObserver).
func (s *DashboardService) BeforeRepoWrite(ctx context.Context, repo, path string) func(string) {
	if repo != rillRepo || s.EditorURL == "" || s.NewRuntime == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, priorLookupTimeout)
	defer cancel()
	names, err := s.NewRuntime(s.EditorURL).ResourcesAt(ctx, path)
	if err != nil {
		s.logger().Debug("dashboard status: could not record the resources before a write", "path", path, "error", err)
		return nil
	}
	return func(newSHA string) { s.rememberPrior(path, newSHA, names) }
}

func (s *DashboardService) rememberPrior(path, sha string, names []RillResourceName) {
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
	s.prior[priorKey{path, sha}] = priorEntry{names: names, at: now}
}

func (s *DashboardService) priorNames(path, sha string) []RillResourceName {
	s.priorMu.Lock()
	defer s.priorMu.Unlock()
	return s.prior[priorKey{path, sha}].names
}

// GetChangeStatus reports what Rill did with each file of a change set,
// long-polling up to req.Wait (capped at MaxChangeWait) for final states.
func (s *DashboardService) GetChangeStatus(ctx context.Context, callerID core.UserID, req ChangeRequest) (*ChangeStatus, error) {
	c, err := s.newCheck(ctx, callerID, req)
	if err != nil {
		return nil, err
	}
	return c.run(ctx, min(max(req.Wait, 0), MaxChangeWait)), nil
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
	for {
		status, confirming := c.observe(ctx)
		now := c.svc.now()
		overdue := !now.Before(deadline) && (!confirming || now.Sub(deadline) > settleGap+fastPoll)
		if status.allFinal() || ctx.Err() != nil || c.rt == nil || overdue {
			return status
		}
		if err := c.svc.sleep(ctx, pollInterval(now.Sub(start), deadline.Sub(now), confirming)); err != nil {
			return status // a cancelled wait answers with what it has
		}
	}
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
		return c.allFiles(ChangeUnavailable, detailNotConfigured), false
	}
	state, err := c.rt.ProjectState(ctx)
	if err != nil {
		c.svc.logger().Debug("dashboard status: Rill unreachable", "error", err)
		return c.allFiles(ChangeUnavailable, detailUnreachable), false
	}
	if state.Initializing {
		return c.allFiles(ChangeUnavailable, detailStarting), false
	}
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

func (c *changeCheck) allFiles(state ChangeState, detail string) *ChangeStatus {
	files := make([]FileChangeStatus, len(c.req.Files))
	for i, f := range c.req.Files {
		files[i] = FileChangeStatus{Path: f.Path, SHA: f.SHA, State: state, Detail: detail}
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

	// 2. Parsed: the parser ran after the file landed, or long enough has
	// passed that Rill is not going to parse it.
	if p.ParserUpdatedOn.Before(file.UpdatedOn) && c.svc.now().Sub(file.UpdatedOn) < parseGrace {
		c.obs[i] = nil
		out.State = ChangeReconciling
		out.Detail = "Rill is reading the file."
		return out, false
	}

	// 3. Settled. The affected resources are the file's resources now, those
	// it defined before the save (a parse error deletes them), and everything
	// depending on either.
	current := p.definedBy(f.Path)
	affected := withDependents(append(current, c.svc.priorNames(f.Path, f.SHA)...), p.Resources)
	out.Affected = affectedList(affected, p.byName, f.Path)
	if confirming, settled := c.settle(i, affected, p, &out); !settled {
		return out, confirming
	}

	// 4. Verdict.
	verdict(f.Path, len(current) > 0, affected, p, &out)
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

// verdict sets the final state from parse errors for the file and reconcile
// errors on the affected resources, which it lists as problems: parse errors
// first, then the resources in the order affected names them (the file's own
// before their dependents).
func verdict(path string, definesNow bool, affected []RillResourceName, p *project, out *FileChangeStatus) {
	rejected := parseProblems(path, p, out)
	rejected = reconcileProblems(path, affected, p, out) || rejected
	switch {
	case rejected:
		out.State = ChangeRejected
	case !definesNow && len(out.Problems) == 0 && path != "rill.yaml":
		out.State = ChangeNotLoaded
		out.Detail = "Rill has the file but loads nothing from it (an ignored path, or a file Rill does not read on its own)."
	default:
		out.State = ChangeLoaded
	}
}

// parseProblems adds the file's parse errors; true if one is not a warning.
func parseProblems(path string, p *project, out *FileChangeStatus) bool {
	rejected := false
	for _, pe := range p.ParseErrors {
		if pe.Path == path {
			out.Problems = append(out.Problems, ChangeProblem{Path: pe.Path, Line: pe.Line, Message: pe.Message, Warning: pe.Warning})
			rejected = rejected || !pe.Warning
		}
	}
	return rejected
}

// reconcileProblems adds the affected resources' reconcile errors and
// warnings; true if there is an error.
func reconcileProblems(path string, affected []RillResourceName, p *project, out *FileChangeStatus) bool {
	rejected := false
	for _, n := range affected {
		r, ok := p.byName[n]
		if !ok {
			continue
		}
		rp := firstPath(r, path)
		if r.ReconcileError != "" {
			rejected = true
			out.Problems = append(out.Problems, ChangeProblem{Path: rp, Message: r.ReconcileError, ResourceKind: n.Kind, ResourceName: n.Name})
		}
		for _, w := range r.ReconcileWarnings {
			out.Problems = append(out.Problems, ChangeProblem{Path: rp, Message: w, ResourceKind: n.Kind, ResourceName: n.Name, Warning: true})
		}
	}
	return rejected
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
		if st.LastError != "" {
			out.Detail += " Last sync error: " + st.LastError
		}
		return
	}
	if c.req.CommitSHA != "" && st.Head != "" && st.Head != c.req.CommitSHA {
		out.Detail = fmt.Sprintf("Rill has not picked up this save yet (its copy is at %s, the save is %s).", short(st.Head), short(c.req.CommitSHA))
	}
}

func (c *changeCheck) syncStatus(ctx context.Context) (ProjectSyncStatus, bool) {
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
func affectedList(names []RillResourceName, byName map[RillResourceName]*RillResource, path string) []AffectedResource {
	out := make([]AffectedResource, 0, len(names))
	for _, n := range names {
		r, ok := byName[n]
		if !ok {
			out = append(out, AffectedResource{Name: n, Path: path, State: ChangeNotLoaded, Own: true})
			continue
		}
		a := AffectedResource{Name: n, Path: firstPath(r, path), Own: slices.Contains(r.Paths, path)}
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
