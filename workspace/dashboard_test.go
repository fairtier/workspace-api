package workspace_test

import (
	"context"
	"crypto/sha1" //nolint:gosec // git's object id
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// fakeRill is a Rill instance whose answers are functions of the fake clock.
type fakeRill struct {
	file    func(now time.Time) (workspace.RillFile, error)
	state   func(now time.Time) (workspace.RillProjectState, error)
	clock   *fakeClock
	stateNo int
}

func (f *fakeRill) GetFile(context.Context, string) (workspace.RillFile, error) {
	return f.file(f.clock.now)
}

func (f *fakeRill) ProjectState(context.Context) (workspace.RillProjectState, error) {
	f.stateNo++
	return f.state(f.clock.now)
}

type fakeClock struct{ now time.Time }

func (c *fakeClock) Now() time.Time { return c.now }

func (c *fakeClock) Sleep(_ context.Context, d time.Duration) error {
	c.now = c.now.Add(d)
	return nil
}

type fakeBlobs struct {
	sha string
	err error
}

func (f fakeBlobs) GetFile(context.Context, core.UserID, string, string) (string, string, error) {
	return "", f.sha, f.err
}

type fakeSync struct{ st workspace.ProjectSyncStatus }

func (f fakeSync) SyncStatus(context.Context, string, string) (workspace.ProjectSyncStatus, error) {
	return f.st, nil
}

type rillWorkspace struct{ rill bool }

func (r rillWorkspace) GetWorkspace(context.Context, string) (*workspace.Workspace, error) {
	return r.ws(), nil
}

func (r rillWorkspace) GetWorkspaceByUser(context.Context, core.UserID) (*workspace.Workspace, error) {
	return r.ws(), nil
}

func (r rillWorkspace) ws() *workspace.Workspace {
	return &workspace.Workspace{Slug: "acme", OnVM: true, RillEnabled: r.rill, CustomerDomain: "acme.example.com"}
}

func blobSHA(content string) string {
	h := sha1.New() //nolint:gosec // git's object id
	fmt.Fprintf(h, "blob %d\x00", len(content))
	h.Write([]byte(content))
	return hex.EncodeToString(h.Sum(nil))
}

var (
	t0      = time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	mvName  = workspace.RillResourceName{Kind: "rill.runtime.v1.MetricsView", Name: "orders"}
	exName  = workspace.RillResourceName{Kind: "rill.runtime.v1.Explore", Name: "orders"}
	cvName  = workspace.RillResourceName{Kind: "rill.runtime.v1.Canvas", Name: "board"}
	cmpName = workspace.RillResourceName{Kind: "rill.runtime.v1.Component", Name: "board--component-0-0"}
)

const (
	mvFile  = "metrics/orders.yaml"
	content = "type: metrics_view\nmodel: orders\n"
)

func idle(n workspace.RillResourceName, path string, version int64, refs ...workspace.RillResourceName) workspace.RillResource {
	return workspace.RillResource{Name: n, Paths: []string{path}, Status: workspace.RillReconcileIdle, Version: version, Refs: refs}
}

// project is the usual healthy project: a metrics view, its explore and a
// canvas whose inline component uses the metrics view.
func project() []workspace.RillResource {
	return []workspace.RillResource{
		idle(mvName, mvFile, 3),
		idle(exName, "dashboards/orders.yaml", 2, mvName),
		idle(cmpName, "dashboards/board.yaml", 2, mvName),
		idle(cvName, "dashboards/board.yaml", 2, cmpName),
	}
}

// onDisk is the saved content on Rill's disk since t0, parsed 300 ms later.
func onDisk(_ time.Time) (workspace.RillFile, error) {
	return workspace.RillFile{Blob: content, UpdatedOn: t0}, nil
}

func parsed(rs []workspace.RillResource, errs ...workspace.RillParseError) func(time.Time) (workspace.RillProjectState, error) {
	return parsedAt(t0.Add(300*time.Millisecond), rs, errs...)
}

func parsedAt(at time.Time, rs []workspace.RillResource, errs ...workspace.RillParseError) func(time.Time) (workspace.RillProjectState, error) {
	return func(time.Time) (workspace.RillProjectState, error) {
		return workspace.RillProjectState{ParserUpdatedOn: at, Resources: rs, ParseErrors: errs}, nil
	}
}

type harness struct {
	svc   *workspace.DashboardService
	rill  *fakeRill
	clock *fakeClock
}

func newHarness(file func(time.Time) (workspace.RillFile, error), state func(time.Time) (workspace.RillProjectState, error)) *harness {
	clock := &fakeClock{now: t0.Add(400 * time.Millisecond)}
	rill := &fakeRill{file: file, state: state, clock: clock}
	return &harness{
		clock: clock,
		rill:  rill,
		svc: &workspace.DashboardService{
			Workspaces: rillWorkspace{rill: true},
			Repo:       fakeBlobs{sha: blobSHA(content)},
			EditorURL:  "http://rill:9009",
			NewRuntime: func(string) workspace.RillRuntime { return rill },
			Now:        clock.Now,
			Sleep:      clock.Sleep,
		},
	}
}

// savedOver records the project as it was before the save (the pre-write
// lookup), as BoxRepoService does around a commit.
func (h *harness) savedOver(path string, before []workspace.RillResource) {
	real := h.svc.NewRuntime
	beforeRill := &fakeRill{clock: h.clock, file: onDisk, state: parsedAt(t0.Add(-time.Second), before)}
	h.svc.NewRuntime = func(string) workspace.RillRuntime { return beforeRill }
	after := h.svc.BeforeRepoWrite(context.Background(), "rill", path)
	h.svc.NewRuntime = real
	after(blobSHA(content))
	h.svc.WaitRecorded(path)
}

func (h *harness) ask(t *testing.T, wait time.Duration) workspace.FileChangeStatus {
	t.Helper()
	st, err := h.svc.GetChangeStatus(context.Background(), "u1", workspace.ChangeRequest{
		Files: []workspace.ChangedFile{{Path: mvFile, SHA: blobSHA(content)}},
		Wait:  wait,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Files) != 1 || st.State != st.Files[0].State {
		t.Fatalf("overall state %v does not match the one file's %+v", st.State, st.Files)
	}
	return st.Files[0]
}

func TestChangeStatus_Loaded(t *testing.T) {
	h := newHarness(onDisk, parsed(project()))
	fs := h.ask(t, 20*time.Second)
	if fs.State != workspace.ChangeLoaded || len(fs.Problems) != 0 {
		t.Fatalf("got %+v", fs)
	}
	if len(fs.Affected) != 4 {
		t.Fatalf("own metrics view + explore + component + canvas, got %+v", fs.Affected)
	}
	if took := h.clock.now.Sub(t0.Add(400 * time.Millisecond)); took < time.Second || took > 2*time.Second {
		t.Fatalf("a settled change takes two observations a second apart, took %s", took)
	}
}

func TestChangeStatus_ZeroWaitStillConfirms(t *testing.T) {
	h := newHarness(onDisk, parsed(project()))
	if fs := h.ask(t, 0); fs.State != workspace.ChangeLoaded {
		t.Fatalf("got %+v", fs)
	}
}

func TestChangeStatus_SyncLag(t *testing.T) {
	// The clone pulls at t0+3s; Rill parses 300 ms later.
	file := func(now time.Time) (workspace.RillFile, error) {
		if now.Before(t0.Add(3 * time.Second)) {
			return workspace.RillFile{Blob: "old", UpdatedOn: t0.Add(-time.Hour)}, nil
		}
		return workspace.RillFile{Blob: content, UpdatedOn: t0.Add(3 * time.Second)}, nil
	}
	state := func(now time.Time) (workspace.RillProjectState, error) {
		at := t0.Add(-time.Hour)
		if !now.Before(t0.Add(3300 * time.Millisecond)) {
			at = t0.Add(3300 * time.Millisecond)
		}
		return workspace.RillProjectState{ParserUpdatedOn: at, Resources: project()}, nil
	}
	h := newHarness(file, state)
	if fs := h.ask(t, 0); fs.State != workspace.ChangePendingSync {
		t.Fatalf("before the pull: %+v", fs)
	}
	if fs := h.ask(t, 20*time.Second); fs.State != workspace.ChangeLoaded {
		t.Fatalf("after the pull: %+v", fs)
	}
}

func TestChangeStatus_MissingOnDisk(t *testing.T) {
	h := newHarness(func(time.Time) (workspace.RillFile, error) { return workspace.RillFile{}, workspace.ErrRillFileMissing },
		parsed(project()))
	if fs := h.ask(t, 0); fs.State != workspace.ChangePendingSync {
		t.Fatalf("got %+v", fs)
	}
}

func TestChangeStatus_ParseErrorDeletesResources(t *testing.T) {
	// After the save the metrics view is gone; its explore fails on it.
	rs := []workspace.RillResource{
		{
			Name: exName, Paths: []string{"dashboards/orders.yaml"}, Status: workspace.RillReconcileIdle, Version: 5,
			Refs: []workspace.RillResourceName{mvName}, ReconcileError: "dependency error: resource MetricsView/orders not found",
		},
	}
	pe := workspace.RillParseError{Path: mvFile, Line: 7, Message: "yaml: line 7: mapping values are not allowed in this context"}
	h := newHarness(onDisk, parsed(rs, pe))
	h.savedOver(mvFile, project()) // the file defined the metrics view before the save

	fs := h.ask(t, 20*time.Second)
	if fs.State != workspace.ChangeRejected {
		t.Fatalf("got %+v", fs)
	}
	if fs.Problems[0] != (workspace.ChangeProblem{Path: mvFile, Line: 7, Message: pe.Message}) {
		t.Fatalf("the parse error comes first, with its line, as Rill wrote it: %+v", fs.Problems)
	}
	var sawMV, sawEx bool
	for _, a := range fs.Affected {
		sawMV = sawMV || (a.Name == mvName && a.State == workspace.ChangeNotLoaded && a.Own)
		sawEx = sawEx || (a.Name == exName && a.State == workspace.ChangeRejected && !a.Own)
	}
	if !sawMV || !sawEx {
		t.Fatalf("affected must name the deleted metrics view and the explore it broke: %+v", fs.Affected)
	}
}

func TestChangeStatus_ParseErrorWithoutPriorStillRejected(t *testing.T) {
	pe := workspace.RillParseError{Path: mvFile, Line: 2, Message: "yaml: bad"}
	h := newHarness(onDisk, parsed(nil, pe))
	if fs := h.ask(t, 20*time.Second); fs.State != workspace.ChangeRejected {
		t.Fatalf("got %+v", fs)
	}
}

func TestChangeStatus_WarningDoesNotReject(t *testing.T) {
	pe := workspace.RillParseError{Path: mvFile, Line: 2, Message: "deprecated key", Warning: true}
	h := newHarness(onDisk, parsed(project(), pe))
	fs := h.ask(t, 20*time.Second)
	if fs.State != workspace.ChangeLoaded || len(fs.Problems) != 1 || !fs.Problems[0].Warning {
		t.Fatalf("got %+v", fs)
	}
}

func TestChangeStatus_ReconcileError(t *testing.T) {
	rs := project()
	rs[0].ReconcileError = `failed to validate dimension "zone": column "zonee" not found in table`
	h := newHarness(onDisk, parsed(rs))
	fs := h.ask(t, 20*time.Second)
	if fs.State != workspace.ChangeRejected || fs.Problems[0].ResourceName != "orders" || fs.Problems[0].Message != rs[0].ReconcileError {
		t.Fatalf("got %+v", fs)
	}
}

func TestChangeStatus_TransitiveDependentBroken(t *testing.T) {
	// The metrics view loads, but a measure the canvas uses is gone.
	rs := project()
	rs[2].ReconcileError = `measure "revenue" not found`
	h := newHarness(onDisk, parsed(rs))
	h.savedOver(mvFile, project())
	fs := h.ask(t, 20*time.Second)
	if fs.State != workspace.ChangeRejected {
		t.Fatalf("got %+v", fs)
	}
	if p := fs.Problems[0]; p.Path != "dashboards/board.yaml" || p.ResourceName != cmpName.Name {
		t.Fatalf("the problem names the component and its file: %+v", fs.Problems)
	}
}

func TestChangeStatus_RunningPastDeadline(t *testing.T) {
	rs := project()
	rs[0].Status = workspace.RillReconcileRunning
	h := newHarness(onDisk, parsed(rs))
	start := h.clock.now
	fs := h.ask(t, 20*time.Second)
	if fs.State != workspace.ChangeReconciling || !strings.Contains(fs.Detail, "minutes") {
		t.Fatalf("got %+v", fs)
	}
	if took := h.clock.now.Sub(start); took < 20*time.Second || took > 21*time.Second {
		t.Fatalf("a long-poll returns at its deadline, took %s", took)
	}
}

func TestChangeStatus_WaitIsCapped(t *testing.T) {
	rs := project()
	rs[0].Status = workspace.RillReconcilePending
	h := newHarness(onDisk, parsed(rs))
	start := h.clock.now
	h.ask(t, time.Hour)
	if took := h.clock.now.Sub(start); took > workspace.MaxChangeWait+time.Second {
		t.Fatalf("waited %s, cap is %s", took, workspace.MaxChangeWait)
	}
}

func TestChangeStatus_VersionMovesMeansNotSettled(t *testing.T) {
	// Idle every time it is looked at, but its version moves until t0+3s.
	state := func(now time.Time) (workspace.RillProjectState, error) {
		rs := project()
		if now.Before(t0.Add(3 * time.Second)) {
			rs[0].Version = now.UnixMilli()
		}
		return workspace.RillProjectState{ParserUpdatedOn: t0.Add(300 * time.Millisecond), Resources: rs}, nil
	}
	h := newHarness(onDisk, state)
	fs := h.ask(t, 20*time.Second)
	if fs.State != workspace.ChangeLoaded || h.clock.now.Before(t0.Add(4*time.Second)) {
		t.Fatalf("settled only after the version stopped moving: %+v at %s", fs, h.clock.now.Sub(t0))
	}
}

func TestChangeStatus_ParserLagNeverTakenAsRead(t *testing.T) {
	// The parser has not run since the file landed, and the file defines
	// resources: Rill does parse it, so the stale resources must not be judged.
	state := func(time.Time) (workspace.RillProjectState, error) {
		return workspace.RillProjectState{ParserUpdatedOn: t0.Add(-time.Minute), Resources: project()}, nil
	}
	h := newHarness(onDisk, state)
	if fs := h.ask(t, 20*time.Second); fs.State != workspace.ChangeReconciling {
		t.Fatalf("got %+v", fs)
	}
}

func TestChangeStatus_IgnoredAfterGrace(t *testing.T) {
	// The file defines nothing and the parser never rereads it: an ignored
	// path, taken as read once parseGrace has passed.
	state := func(time.Time) (workspace.RillProjectState, error) {
		return workspace.RillProjectState{ParserUpdatedOn: t0.Add(-time.Minute), Resources: project()[1:]}, nil
	}
	h := newHarness(onDisk, state)
	if fs := h.ask(t, 0); fs.State != workspace.ChangeReconciling {
		t.Fatalf("inside the grace: %+v", fs)
	}
	if fs := h.ask(t, 20*time.Second); fs.State != workspace.ChangeNotLoaded {
		t.Fatalf("after the grace: %+v", fs)
	}
}

func TestChangeStatus_BrokenRillYAMLRejectsEveryFile(t *testing.T) {
	// Rill skips every reparse while rill.yaml does not parse; the resources
	// it reports are the old, healthy ones.
	pe := workspace.RillParseError{Path: "rill.yaml", Line: 3, Message: "yaml: bad olap_connector"}
	h := newHarness(onDisk, parsed(project(), pe))
	fs := h.ask(t, 20*time.Second)
	if fs.State != workspace.ChangeRejected || fs.Problems[0].Path != "rill.yaml" {
		t.Fatalf("got %+v", fs)
	}
}

func TestChangeStatus_RillYAMLWaitsForTheWholeProject(t *testing.T) {
	// A rill.yaml change re-reconciles everything; one resource still runs.
	rs := project()
	rs[3].Status = workspace.RillReconcileRunning
	h := newHarness(onDisk, parsed(rs))
	st, err := h.svc.GetChangeStatus(context.Background(), "u1", workspace.ChangeRequest{
		Files: []workspace.ChangedFile{{Path: "rill.yaml", SHA: blobSHA(content)}},
		Wait:  20 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if st.State != workspace.ChangeReconciling || len(st.Files[0].Affected) != 4 {
		t.Fatalf("got %+v", st.Files[0])
	}
}

func TestChangeStatus_SidecarReadOncePerObservation(t *testing.T) {
	h := newHarness(func(time.Time) (workspace.RillFile, error) { return workspace.RillFile{Blob: "old"}, nil }, parsed(project()))
	h.svc.Snapshots = &workspace.StaticBoxCredentials{Slug: "acme", SnapshotToken: "tok"}
	sc := &countingSync{}
	h.svc.SyncStatus = sc
	files := make([]workspace.ChangedFile, 10)
	for i := range files {
		files[i] = workspace.ChangedFile{Path: fmt.Sprintf("metrics/m%d.yaml", i), SHA: blobSHA(content)}
	}
	if _, err := h.svc.GetChangeStatus(context.Background(), "u1", workspace.ChangeRequest{Files: files}); err != nil {
		t.Fatal(err)
	}
	if sc.n != 1 {
		t.Fatalf("sidecar read %d times in one observation", sc.n)
	}
}

type countingSync struct{ n int }

func (c *countingSync) SyncStatus(context.Context, string, string) (workspace.ProjectSyncStatus, error) {
	c.n++
	return workspace.ProjectSyncStatus{State: "behind"}, nil
}

// slowRill hangs on every call until its context ends.
type slowRill struct{ fakeRill }

func (s *slowRill) ProjectState(ctx context.Context) (workspace.RillProjectState, error) {
	<-ctx.Done()
	return workspace.RillProjectState{}, ctx.Err()
}

func TestChangeStatus_HungRillIsCutOff(t *testing.T) {
	h := newHarness(onDisk, parsed(project()))
	h.svc.Now, h.svc.Sleep = nil, nil // real clock: the cut-off is a real context deadline
	slow := &slowRill{}
	h.svc.NewRuntime = func(string) workspace.RillRuntime { return slow }
	start := time.Now()
	fs := h.ask(t, 0)
	if fs.State != workspace.ChangeUnavailable {
		t.Fatalf("got %+v", fs)
	}
	if took := time.Since(start); took > 6*time.Second {
		t.Fatalf("a hung Rill held the call for %s", took)
	}
}

func TestBeforeRepoWrite_HungRillDoesNotDelaySave(t *testing.T) {
	h := newHarness(onDisk, parsed(project()))
	slow := &slowRill{}
	h.svc.NewRuntime = func(string) workspace.RillRuntime { return slow }
	start := time.Now()
	after := h.svc.BeforeRepoWrite(context.Background(), "rill", mvFile)
	after("")
	if took := time.Since(start); took > 100*time.Millisecond {
		t.Fatalf("the pre-write lookup delayed the save by %s", took)
	}
}

func TestChangeStatus_NotLoaded(t *testing.T) {
	// Parsed, no parse error, no resource from the file.
	h := newHarness(onDisk, parsed(project()[1:2]))
	fs := h.ask(t, 20*time.Second)
	if fs.State != workspace.ChangeNotLoaded {
		t.Fatalf("got %+v", fs)
	}
}

func TestChangeStatus_Superseded(t *testing.T) {
	h := newHarness(func(time.Time) (workspace.RillFile, error) { return workspace.RillFile{Blob: "newer"}, nil }, parsed(project()))
	h.svc.Repo = fakeBlobs{sha: blobSHA("newer")}
	if fs := h.ask(t, 20*time.Second); fs.State != workspace.ChangeSuperseded {
		t.Fatalf("got %+v", fs)
	}
	h.svc.Repo = fakeBlobs{err: workspace.ErrRepoFileNotFound}
	if fs := h.ask(t, 0); fs.State != workspace.ChangeSuperseded {
		t.Fatalf("deleted since: %+v", fs)
	}
}

func TestChangeStatus_SidecarBlocked(t *testing.T) {
	for state, want := range map[string]string{
		"dirty":    "unsaved edits of its own",
		"ahead":    "not yet pushed",
		"diverged": "diverged",
	} {
		t.Run(state, func(t *testing.T) {
			h := newHarness(func(time.Time) (workspace.RillFile, error) { return workspace.RillFile{Blob: "edited in Rill"}, nil }, parsed(project()))
			h.svc.Snapshots = &workspace.StaticBoxCredentials{Slug: "acme", SnapshotToken: "tok"}
			h.svc.SyncStatus = fakeSync{st: workspace.ProjectSyncStatus{State: state}}
			fs := h.ask(t, 0)
			if fs.State != workspace.ChangeBlocked || !strings.Contains(fs.Detail, want) {
				t.Fatalf("got %+v", fs)
			}
		})
	}
	t.Run("behind is just lag", func(t *testing.T) {
		h := newHarness(func(time.Time) (workspace.RillFile, error) { return workspace.RillFile{Blob: "old"}, nil }, parsed(project()))
		h.svc.Snapshots = &workspace.StaticBoxCredentials{Slug: "acme", SnapshotToken: "tok"}
		h.svc.SyncStatus = fakeSync{st: workspace.ProjectSyncStatus{State: "behind"}}
		if fs := h.ask(t, 0); fs.State != workspace.ChangePendingSync {
			t.Fatalf("got %+v", fs)
		}
	})
}

func TestChangeStatus_Initializing(t *testing.T) {
	h := newHarness(onDisk, func(time.Time) (workspace.RillProjectState, error) {
		return workspace.RillProjectState{Initializing: true}, nil
	})
	fs := h.ask(t, 0)
	if fs.State != workspace.ChangeUnavailable || !strings.Contains(fs.Detail, "starting") {
		t.Fatalf("got %+v", fs)
	}
}

func TestChangeStatus_Unreachable(t *testing.T) {
	h := newHarness(onDisk, func(time.Time) (workspace.RillProjectState, error) {
		return workspace.RillProjectState{}, errors.New("dial tcp: connection refused")
	})
	fs := h.ask(t, 3*time.Second)
	if fs.State != workspace.ChangeUnavailable {
		t.Fatalf("got %+v", fs)
	}
	if strings.Contains(fs.Detail, "connection refused") {
		t.Fatalf("transport detail stays in the log: %q", fs.Detail)
	}
}

func TestChangeStatus_NotConfigured(t *testing.T) {
	h := newHarness(onDisk, parsed(project()))
	h.svc.EditorURL = ""
	if fs := h.ask(t, 20*time.Second); fs.State != workspace.ChangeUnavailable {
		t.Fatalf("got %+v", fs)
	}
	if h.rill.stateNo != 0 {
		t.Fatal("no Rill is asked without an address")
	}
}

func TestChangeStatus_Validation(t *testing.T) {
	h := newHarness(onDisk, parsed(project()))
	good := blobSHA(content)
	for name, req := range map[string]workspace.ChangeRequest{
		"no files":     {},
		"short sha":    {Files: []workspace.ChangedFile{{Path: mvFile, SHA: "abc1234"}}},
		"bad path":     {Files: []workspace.ChangedFile{{Path: "../x.yaml", SHA: good}}},
		"hidden path":  {Files: []workspace.ChangedFile{{Path: ".env", SHA: good}}},
		"bad commit":   {CommitSHA: "main", Files: []workspace.ChangedFile{{Path: mvFile, SHA: good}}},
		"viewer":       {Target: workspace.DashboardTargetViewer, Files: []workspace.ChangedFile{{Path: mvFile, SHA: good}}},
		"rill is off ": {Files: []workspace.ChangedFile{{Path: mvFile, SHA: good}}},
	} {
		t.Run(name, func(t *testing.T) {
			if name == "rill is off " {
				h.svc.Workspaces = rillWorkspace{rill: false}
				defer func() { h.svc.Workspaces = rillWorkspace{rill: true} }()
			}
			if _, err := h.svc.GetChangeStatus(context.Background(), "u1", req); err == nil {
				t.Fatal("want an error")
			}
		})
	}
}

func TestChangeStatus_OverallIsWorstFile(t *testing.T) {
	rs := project()
	rs[1].ReconcileError = "boom"
	h := newHarness(onDisk, parsed(rs))
	st, err := h.svc.GetChangeStatus(context.Background(), "u1", workspace.ChangeRequest{
		Files: []workspace.ChangedFile{
			{Path: mvFile, SHA: blobSHA(content)},
			{Path: "dashboards/orders.yaml", SHA: blobSHA(content)},
		},
		Wait: 20 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	if st.State != workspace.ChangeRejected {
		t.Fatalf("got %v", st.State)
	}
}

func TestBeforeRepoWrite_OnlyRill(t *testing.T) {
	h := newHarness(onDisk, parsed(project()))
	if h.svc.BeforeRepoWrite(context.Background(), "transformations", "models/a.sql") != nil {
		t.Fatal("only the rill repo is Rill's")
	}
	h.svc.EditorURL = ""
	if h.svc.BeforeRepoWrite(context.Background(), "rill", mvFile) != nil {
		t.Fatal("nothing to record without a Rill")
	}
}

func TestChangeStatus_PreExistingDependentErrorDoesNotReject(t *testing.T) {
	// The explore was broken, with this same error, before the save.
	broken := func() []workspace.RillResource {
		rs := project()
		rs[1].ReconcileError = `dimension "zone" not found`
		return rs
	}
	h := newHarness(onDisk, parsed(broken()))
	h.savedOver(mvFile, broken())
	fs := h.ask(t, 20*time.Second)
	if fs.State != workspace.ChangeLoaded {
		t.Fatalf("a dependent's old error is not this save's: %+v", fs)
	}
	if len(fs.Problems) != 1 || !fs.Problems[0].PreExisting || fs.Problems[0].ResourceName != exName.Name {
		t.Fatalf("reported as pre-existing: %+v", fs.Problems)
	}
	var marked bool
	for _, a := range fs.Affected {
		marked = marked || (a.Name == exName && a.PreExisting && a.State == workspace.ChangeRejected)
	}
	if !marked {
		t.Fatalf("affected marks it pre-existing: %+v", fs.Affected)
	}
}

func TestChangeStatus_ChangedDependentErrorRejects(t *testing.T) {
	before := project()
	before[1].ReconcileError = `dimension "zone" not found`
	after := project()
	after[1].ReconcileError = `measure "revenue" not found`
	h := newHarness(onDisk, parsed(after))
	h.savedOver(mvFile, before)
	if fs := h.ask(t, 20*time.Second); fs.State != workspace.ChangeRejected || fs.Problems[0].PreExisting {
		t.Fatalf("a changed error is the save's: %+v", fs)
	}
}

func TestChangeStatus_OwnErrorRejectsEvenIfItWasThereBefore(t *testing.T) {
	broken := func() []workspace.RillResource {
		rs := project()
		rs[0].ReconcileError = `column "zonee" not found`
		return rs
	}
	h := newHarness(onDisk, parsed(broken()))
	h.savedOver(mvFile, broken())
	if fs := h.ask(t, 20*time.Second); fs.State != workspace.ChangeRejected || fs.Problems[0].PreExisting {
		t.Fatalf("the file's own error is still the file's: %+v", fs)
	}
}

func TestChangeStatus_NoBeforeRecordSaysSo(t *testing.T) {
	rs := project()
	rs[1].ReconcileError = `dimension "zone" not found`
	h := newHarness(onDisk, parsed(rs)) // no savedOver: as after an API restart
	fs := h.ask(t, 20*time.Second)
	if fs.State != workspace.ChangeLoaded || !strings.Contains(fs.Detail, "no usable record") || fs.Problems[0].PreExisting {
		t.Fatalf("got %+v", fs)
	}
}

func TestChangeStatus_UnavailableReasons(t *testing.T) {
	h := newHarness(onDisk, func(time.Time) (workspace.RillProjectState, error) {
		return workspace.RillProjectState{Initializing: true}, nil
	})
	if fs := h.ask(t, 0); fs.UnavailableReason != workspace.UnavailableStarting {
		t.Fatalf("starting: %+v", fs)
	}
	h.svc.EditorURL = ""
	if fs := h.ask(t, 0); fs.UnavailableReason != workspace.UnavailableNotConfigured {
		t.Fatalf("not configured: %+v", fs)
	}
	h = newHarness(onDisk, func(time.Time) (workspace.RillProjectState, error) {
		return workspace.RillProjectState{}, errors.New("refused")
	})
	if fs := h.ask(t, 0); fs.UnavailableReason != workspace.UnavailableUnreachable {
		t.Fatalf("unreachable: %+v", fs)
	}
}

func TestChangeStatus_SecondBadSaveStaysRejected(t *testing.T) {
	clean := project()
	broken := project()
	broken[1].ReconcileError = `measure "revenue" not found`
	h := newHarness(onDisk, parsed(broken))
	h.savedOver(mvFile, clean)  // save 1 broke the explore
	h.savedOver(mvFile, broken) // save 2, a failed fix, starts from that
	if fs := h.ask(t, 20*time.Second); fs.State != workspace.ChangeRejected || fs.Problems[0].PreExisting {
		t.Fatalf("the error came from this run of saves: %+v", fs)
	}
}

func TestChangeStatus_RecordTakenAfterRillReadTheSaveIsNotUsed(t *testing.T) {
	broken := project()
	broken[1].ReconcileError = `measure "revenue" not found`
	h := newHarness(onDisk, parsed(broken))
	// The lookup lost the race: Rill had already read the save.
	beforeRill := &fakeRill{clock: h.clock, file: onDisk, state: parsed(broken)}
	real := h.svc.NewRuntime
	h.svc.NewRuntime = func(string) workspace.RillRuntime { return beforeRill }
	h.svc.BeforeRepoWrite(context.Background(), "rill", mvFile)(blobSHA(content))
	h.svc.NewRuntime = real
	fs := h.ask(t, 20*time.Second)
	if fs.Problems[0].PreExisting || !strings.Contains(fs.Detail, "no usable record") {
		t.Fatalf("a late record proves nothing: %+v", fs)
	}
}

func TestChangeStatus_LateFirstRecordTaintsTheRun(t *testing.T) {
	broken := project()
	broken[1].ReconcileError = `measure "revenue" not found`
	h := newHarness(onDisk, parsed(broken))
	late := &fakeRill{clock: h.clock, file: onDisk, state: parsed(broken)}
	real := h.svc.NewRuntime
	h.svc.NewRuntime = func(string) workspace.RillRuntime { return late }
	h.svc.BeforeRepoWrite(context.Background(), "rill", mvFile)(blobSHA(content))
	h.svc.WaitRecorded(mvFile)
	h.svc.NewRuntime = real
	_ = h.ask(t, 20*time.Second) // the check of save 1 finds its record late
	_ = h.clock.Sleep(context.Background(), time.Second)
	h.savedOver(mvFile, broken) // save 2, chained from the late record
	if fs := h.ask(t, 20*time.Second); fs.State == workspace.ChangeLoaded && fs.Problems[0].PreExisting {
		t.Fatalf("a run started from a late record excuses nothing: %+v", fs)
	}
}
