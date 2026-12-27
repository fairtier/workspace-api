package postgres

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/fairtier/workspace-api/mcpserver"
	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

// An agent starts no data flow (workspace/agentcall.go), against real rows:
// the definition-file guards of workflows and transformations, the
// sweep-window race with a person's push, the pipelines repo's same race,
// and code an engine runs going to a proposal's branch. The last test drives
// it all through /mcp.

// branchingGit is memRepoClient with branches and pull requests. The
// default branch is memRepoClient's files, the one the mirrors read.
type branchingGit struct {
	*memRepoClient
	mu       sync.Mutex
	branches map[string]map[string]map[string]string // repo → branch → path → content
	prs      []*gitPR
}

type gitPR struct {
	repo, branch string
	pr           workspace.PullRequest
}

func newBranchingGit(c *memRepoClient) *branchingGit {
	return &branchingGit{memRepoClient: c, branches: map[string]map[string]map[string]string{}}
}

func (g *branchingGit) branch(repo, name string) map[string]string {
	return g.branches[repo][name]
}

func (g *branchingGit) ListTreeAt(_ context.Context, repo, ref string) ([]workspace.RepoFileEntry, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	files, ok := g.branches[repo][ref]
	if !ok {
		return nil, workspace.ErrRepoFileNotFound
	}
	var out []workspace.RepoFileEntry
	for p, c := range files {
		out = append(out, workspace.RepoFileEntry{Path: p, SHA: blobSHA(c)})
	}
	return out, nil
}

func (g *branchingGit) GetContentsAt(ctx context.Context, repo, path, ref string) (string, string, error) {
	g.mu.Lock()
	files, ok := g.branches[repo][ref]
	g.mu.Unlock()
	if !ok {
		return g.memRepoClient.GetContentsAt(ctx, repo, path, ref)
	}
	c, ok := files[path]
	if !ok {
		return "", "", workspace.ErrRepoFileNotFound
	}
	return c, blobSHA(c), nil
}

func (g *branchingGit) BranchExists(_ context.Context, repo, branch string) (bool, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	_, ok := g.branches[repo][branch]
	return ok, nil
}

func (g *branchingGit) PutContentsOnBranch(_ context.Context, repo, path, content, sha, _ string, _ *workspace.CommitAuthor, branch string, newBranch bool) (workspace.RepoPutResult, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.branches[repo] == nil {
		g.branches[repo] = map[string]map[string]string{}
	}
	files, exists := g.branches[repo][branch]
	switch {
	case newBranch && exists:
		return workspace.RepoPutResult{}, workspace.ErrRepoFileChanged
	case !newBranch && !exists:
		return workspace.RepoPutResult{}, errors.New("no such branch")
	case newBranch:
		files = maps.Clone(g.repo(repo))
		g.branches[repo][branch] = files
	}
	if cur, ok := files[path]; (ok && blobSHA(cur) != sha) || (!ok && sha != "") {
		if newBranch {
			delete(g.branches[repo], branch)
		}
		return workspace.RepoPutResult{}, workspace.ErrRepoFileChanged
	}
	files[path] = content
	return workspace.RepoPutResult{SHA: blobSHA(content)}, nil
}

func (g *branchingGit) PullRequestFor(_ context.Context, repo, branch string) (*workspace.PullRequest, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for i := len(g.prs) - 1; i >= 0; i-- {
		if p := g.prs[i]; p.repo == repo && p.branch == branch {
			pr := p.pr
			return &pr, nil
		}
	}
	return nil, nil
}

func (g *branchingGit) OpenPullRequest(_ context.Context, repo, branch, _, _ string) (*workspace.PullRequest, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	p := &gitPR{repo: repo, branch: branch, pr: workspace.PullRequest{Number: int64(len(g.prs) + 1), URL: "https://git.example.test/pr", Open: true}}
	g.prs = append(g.prs, p)
	return &p.pr, nil
}

// merge is a person merging the proposal's pull request: its files land on
// the default branch.
func (g *branchingGit) merge(t *testing.T, repo, branch string) {
	t.Helper()
	g.mu.Lock()
	defer g.mu.Unlock()
	maps.Copy(g.repo(repo), g.branches[repo][branch])
	for _, p := range g.prs {
		if p.repo == repo && p.branch == branch {
			p.pr.Open = false
		}
	}
}

// agentRepo is the box repo service with every guard wired, as main does,
// over git.
func agentRepo(f *boxFixture, git workspace.RepoFileClient) *workspace.BoxRepoService {
	svc := boxRepoFor(f.mirrorFixture)
	svc.NewClient = func(string, string, string) workspace.RepoFileClient { return git }
	svc.WorkflowFiles, svc.TransformationFiles = f.flows, f.trans
	return svc
}

func TestAgentDefinitionFiles(t *testing.T) {
	ctx := context.Background()
	agent := workspace.ContextWithAgentCall(ctx)
	f := newBoxFixture(t, "agentfiles")
	p := f.pipeline(t, "orders")
	f.transformation(t, "marts", p.ID)
	f.workflow(t, "nightly", workspace.WorkflowStep{Kind: workspace.StepKindPipeline, PipelineID: p.ID})
	f.render(t)
	svc := agentRepo(f, f.git)
	files := f.git.repo("transformations")
	write := func(path, content string) error {
		sha := ""
		if cur, ok := files[path]; ok {
			sha = blobSHA(cur)
		}
		_, err := svc.PutFileChecked(agent, repoCaller, "transformations", path, content, sha, "m", workspace.Precondition{})
		return err
	}
	var refused *workspace.ErrAgentMayNotStart

	t.Run("a new workflow or transformation file must say enabled: false", func(t *testing.T) {
		for path, content := range map[string]string{
			"workflows/w2.yaml":       "steps:\n  - pipeline: orders\n",
			"workflows/w3.yaml":       "enabled: true\nsteps:\n  - pipeline: orders\n",
			"transformations/t2.yaml": "repo_ref: main\n",
			"transformations/t3.yaml": "repo_ref: main\nenabled: true\n",
		} {
			if err := write(path, content); !errors.As(err, &refused) {
				t.Errorf("%s: err = %v", path, err)
			}
			if _, ok := files[path]; ok {
				t.Errorf("%s was committed", path)
			}
		}
		if err := write("transformations/t2.yaml", "repo_ref: main\nenabled: false\n"); err != nil {
			t.Errorf("new disabled transformation: %v", err)
		}
		if err := write("workflows/w2.yaml", "enabled: false\nsteps:\n  - pipeline: orders\n"); err != nil {
			t.Errorf("new disabled workflow: %v", err)
		}
		f.sweep(t)
		for _, name := range []string{"t2"} {
			tr, err := f.r.GetTransformationByName(ctx, f.slug, name)
			if err != nil || tr.Enabled {
				t.Errorf("adopted %s = %+v, %v", name, tr, err)
			}
		}
		if w, err := f.r.GetWorkflowByName(ctx, f.slug, "w2"); err != nil || w.Enabled {
			t.Errorf("adopted w2 = %+v, %v", w, err)
		}
	})

	t.Run("enabled: off is no boolean, and says so", func(t *testing.T) {
		for path, content := range map[string]string{
			"workflows/w4.yaml":       "enabled: off\nsteps:\n  - pipeline: orders\n",
			"transformations/t4.yaml": "enabled: no\n",
		} {
			err := write(path, content)
			if err == nil || !strings.Contains(err.Error(), "true or false") || errors.As(err, &refused) {
				t.Errorf("%s: err = %v, want the boolean refusal", path, err)
			}
		}
	})

	t.Run("an edit may not enable, and a transformation keeps its code", func(t *testing.T) {
		if err := write("transformations/t2.yaml", "repo_ref: main\nenabled: true\n"); !errors.As(err, &refused) {
			t.Errorf("enabling t2: err = %v", err)
		}
		if err := write("workflows/w2.yaml", "steps:\n  - pipeline: orders\n"); !errors.As(err, &refused) {
			t.Errorf("enabling w2 by leaving enabled out: err = %v", err)
		}
		marts := files["transformations/marts.yaml"]
		for name, content := range map[string]string{
			"another ref": strings.Replace(marts, "repo_ref: main", "repo_ref: proposal/x", 1),
			"a repo url":  "repo_url: https://git.example.test/x.git\n" + marts,
		} {
			if err := write("transformations/marts.yaml", content); !errors.As(err, &refused) || !strings.Contains(err.Error(), "repo_ref") {
				t.Errorf("%s: err = %v", name, err)
			}
		}
		// An enabled one's edit is the agent's, its schedule included.
		if err := write("transformations/marts.yaml", strings.Replace(marts, "repo_ref: main", "repo_ref: main\nschedule: 0 4 * * *", 1)); err != nil {
			t.Errorf("edit of an enabled transformation: %v", err)
		}
	})

	t.Run("a person's disable in git holds against an agent's write before the sweep", func(t *testing.T) {
		f.render(t)
		nightly := files["workflows/nightly.yaml"]
		if !strings.Contains(nightly, "enabled: true") {
			t.Fatalf("nightly:\n%s", nightly)
		}
		f.edit(t, "transformations", "workflows/nightly.yaml", "enabled: true", "enabled: false")
		if err := write("workflows/nightly.yaml", nightly); !errors.As(err, &refused) {
			t.Errorf("agent re-enables nightly before the sweep: err = %v", err)
		}
		marts := files["transformations/marts.yaml"]
		f.edit(t, "transformations", "transformations/marts.yaml", "enabled: true", "enabled: false")
		if err := write("transformations/marts.yaml", marts); !errors.As(err, &refused) {
			t.Errorf("agent re-enables marts before the sweep: err = %v", err)
		}
		// A write based on a sha that is not the file's is refused before
		// anything is judged.
		_, err := svc.PutFileChecked(agent, repoCaller, "transformations", "workflows/nightly.yaml", nightly, blobSHA(nightly), "m", workspace.Precondition{})
		if !errors.Is(err, workspace.ErrRepoFileChanged) {
			t.Errorf("stale sha: err = %v", err)
		}
		f.sweep(t)
		if w, _ := f.r.GetWorkflowByName(ctx, f.slug, "nightly"); w.Enabled {
			t.Error("the person's disable was undone")
		}
	})

	t.Run("an enabled workflow with no render row is no new file", func(t *testing.T) {
		w := f.workflow(t, "fresh", workspace.WorkflowStep{Kind: workspace.StepKindPipeline, PipelineID: p.ID})
		if _, ok := files["workflows/fresh.yaml"]; ok {
			t.Fatal("rendered already")
		}
		// No render row and no file: the agent's file is an edit of an
		// enabled workflow, not a new one.
		if err := write("workflows/fresh.yaml", "steps:\n  - pipeline: orders\n"); err != nil {
			t.Errorf("edit of enabled %s without its render row: %v", w.Name, err)
		}
		// Still no render row, and the file in git says disabled: the adopt
		// pass does not read it, so it does not make the workflow disabled.
		files["workflows/fresh.yaml"] = "enabled: false\nsteps:\n  - pipeline: orders\n"
		if err := write("workflows/fresh.yaml", "enabled: true\nsteps:\n  - pipeline: orders\n"); err != nil {
			t.Errorf("an unread file is no disable: %v", err)
		}
	})

	t.Run("enabled with no value is the default", func(t *testing.T) {
		f.workflow(t, "dawn", workspace.WorkflowStep{Kind: workspace.StepKindPipeline, PipelineID: p.ID})
		f.render(t)
		dawn := files["workflows/dawn.yaml"]
		if err := write("workflows/dawn.yaml", strings.Replace(dawn, "enabled: true", "enabled:", 1)); err != nil {
			t.Errorf("edit of an enabled workflow with enabled: null: %v", err)
		}
	})

	t.Run("a pushed enabled: off counts as a disable", func(t *testing.T) {
		f.workflow(t, "dusk", workspace.WorkflowStep{Kind: workspace.StepKindPipeline, PipelineID: p.ID})
		f.render(t)
		dusk := files["workflows/dusk.yaml"]
		f.edit(t, "transformations", "workflows/dusk.yaml", "enabled: true", "enabled: off")
		err := write("workflows/dusk.yaml", dusk)
		if !errors.As(err, &refused) || !strings.Contains(err.Error(), "this workflow counts as disabled: its current file on the default branch is unreadable") {
			t.Errorf("re-enabling over enabled: off: err = %v", err)
		}
	})
}

// The pipelines repo's write path reads the file a push left too: a disable
// pushed and not taken in yet holds against a write that enables.
func TestPipelineFileWriteSeesAPendingDisable(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "pipependingoff")
	f.pipeline(t, "orders")
	f.render(t)
	svc := agentRepo(f, f.git)
	const path = "pipelines/orders.yaml"
	enabled := f.git.repo("pipelines")[path]
	f.edit(t, "pipelines", path, "enabled: true", "enabled: false")
	_, err := svc.PutFileChecked(workspace.ContextWithAgentCall(ctx), repoCaller, "pipelines", path, enabled, blobSHA(f.git.repo("pipelines")[path]), "m", workspace.Precondition{})
	var invalid *workspace.ErrInvalidSourceConfig
	if !errors.As(err, &invalid) || invalid.Field != "enabled" {
		t.Fatalf("enabling over a pending disable: err = %v", err)
	}
	// The refused write committed nothing; the next sweep takes the push in.
	f.sweep(t)
	if got, _ := f.r.GetPipelineByName(ctx, f.slug, "orders"); got.Enabled {
		t.Error("the person's disable was undone")
	}
}

// An agent's trigger reads the file as well as the row: a person's push that
// disables a pipeline, workflow or transformation, or deletes or garbles its
// file, holds against an agent's run before the sweep takes it in. A
// person's run still reads the row alone.
func TestAgentTriggerSeesAPendingDisable(t *testing.T) {
	ctx := context.Background()
	agent := workspace.ContextWithAgentCall(ctx)
	f := newBoxFixture(t, "agenttrigger")
	p := f.pipeline(t, "orders")
	tr := f.transformation(t, "marts", p.ID)
	w := f.workflow(t, "nightly", workspace.WorkflowStep{Kind: workspace.StepKindPipeline, PipelineID: p.ID})
	f.render(t)
	pipes := f.pipelineService()
	pipes.FileStates = f.pipes
	flows := &workspace.WorkflowService{
		Workspaces: f.pipes.Workspaces, Workflows: f.r, Pipelines: f.r, Transformations: f.r,
		Schemas: f.schemas, FileStates: f.flows,
	}
	trans := &workspace.TransformationService{
		Workspaces: f.pipes.Workspaces, Transformations: f.r, Pipelines: f.r,
		Schemas: f.schemas, FileStates: f.trans,
	}
	trigger := map[string]func(context.Context) error{
		"pipeline": func(ctx context.Context) error {
			_, err := pipes.TriggerPipeline(ctx, repoCaller, p.ID)
			return err
		},
		"workflow": func(ctx context.Context) error {
			_, err := flows.TriggerWorkflow(ctx, repoCaller, w.ID)
			return err
		},
		"transformation": func(ctx context.Context) error {
			_, err := trans.TriggerTransformation(ctx, repoCaller, tr.ID)
			return err
		},
	}
	file := map[string][2]string{
		"pipeline":       {"pipelines", "pipelines/orders.yaml"},
		"workflow":       {"transformations", "workflows/nightly.yaml"},
		"transformation": {"transformations", "transformations/marts.yaml"},
	}
	rendered := map[string]string{}
	for kind, at := range file {
		rendered[kind] = f.git.repo(at[0])[at[1]]
		if !strings.Contains(rendered[kind], "enabled: true") {
			t.Fatalf("%s file:\n%s", kind, rendered[kind])
		}
	}
	restore := func() {
		for kind, at := range file {
			f.git.repo(at[0])[at[1]] = rendered[kind]
		}
	}
	refusedWith := func(t *testing.T, kind, want string) {
		t.Helper()
		err := trigger[kind](agent)
		var refused *workspace.ErrAgentMayNotStart
		if !errors.As(err, &refused) || !strings.Contains(err.Error(), "this "+kind+" counts as disabled: "+want) {
			t.Errorf("agent's %s trigger: err = %v, want the refusal saying %q", kind, err, want)
		}
		if err := trigger[kind](ctx); err != nil {
			t.Errorf("a person's %s trigger: %v", kind, err)
		}
	}

	t.Run("row and file enabled: the agent's trigger runs", func(t *testing.T) {
		for kind, run := range trigger {
			if err := run(agent); err != nil {
				t.Errorf("%s: %v", kind, err)
			}
		}
	})
	t.Run("a pushed enabled: false", func(t *testing.T) {
		defer restore()
		for kind, at := range file {
			f.edit(t, at[0], at[1], "enabled: true", "enabled: false")
			refusedWith(t, kind, "its file on the default branch says enabled: false")
		}
	})
	t.Run("a pushed enabled: off is unreadable", func(t *testing.T) {
		defer restore()
		for kind, at := range file {
			f.edit(t, at[0], at[1], "enabled: true", "enabled: off")
			refusedWith(t, kind, "its current file on the default branch is unreadable")
		}
	})
	t.Run("a deleted file", func(t *testing.T) {
		defer restore()
		for kind, at := range file {
			f.remove(t, at[0], at[1])
			refusedWith(t, kind, "its file was deleted from the default branch")
		}
	})
	t.Run("no enabled line: a workflow runs, a pipeline or transformation does not", func(t *testing.T) {
		defer restore()
		for _, at := range file {
			f.edit(t, at[0], at[1], "enabled: true\n", "")
		}
		if err := trigger["workflow"](agent); err != nil {
			t.Errorf("workflow without enabled: %v", err)
		}
		refusedWith(t, "pipeline", "its current file on the default branch has no enabled value, which a pipeline reads as false")
		refusedWith(t, "transformation", "its current file on the default branch has no enabled value, which a transformation reads as false")
	})
	t.Run("the sweep takes the disable in, and the row refuses as before", func(t *testing.T) {
		f.edit(t, "transformations", "workflows/nightly.yaml", "enabled: true", "enabled: false")
		f.sweep(t)
		err := trigger["workflow"](agent)
		if err == nil || !strings.Contains(err.Error(), "this workflow is disabled; enable it in the Console first") {
			t.Errorf("after the sweep: err = %v", err)
		}
	})
}

// An agent's save that leaves a resource enabled re-renders its file with
// enabled: true, so it is held to the file as well: a disable a person
// pushed and the sweep has not taken in holds against update_pipeline,
// update_workflow and the Set*Enabled calls, and a save that keeps it disabled
// goes through. A person's save reads the row only, as before.
func TestAgentSavesSeeAPendingDisable(t *testing.T) {
	ctx := context.Background()
	agent := workspace.ContextWithAgentCall(ctx)
	f := newBoxFixture(t, "agentsaves")
	p := f.pipeline(t, "orders")
	w := f.workflow(t, "nightly", workspace.WorkflowStep{Kind: workspace.StepKindPipeline, PipelineID: p.ID})
	tr := f.transformation(t, "marts", p.ID)
	f.render(t)
	pipes := f.pipelineService()
	pipes.FileStates = f.pipes
	flows := &workspace.WorkflowService{
		Workspaces: f.pipes.Workspaces, Workflows: f.r, Pipelines: f.r, Transformations: f.r,
		Mirror: f.flows, Schemas: f.schemas, FileStates: f.flows,
	}
	trans := &workspace.TransformationService{
		Workspaces: f.pipes.Workspaces, Transformations: f.r, Pipelines: f.r,
		Mirror: f.trans, Schemas: f.schemas, FileStates: f.trans,
	}
	var refused *workspace.ErrAgentMayNotStart
	wantRefused := func(t *testing.T, what string, err error, kind string) {
		t.Helper()
		if !errors.As(err, &refused) || !strings.Contains(err.Error(), "this "+kind+" counts as disabled: its file on the default branch says enabled: false") || !strings.Contains(err.Error(), "save it with enabled false") {
			t.Errorf("%s: err = %v", what, err)
		}
	}
	updatePipeline := func(ctx context.Context, enabled bool) error {
		cur, err := f.r.GetPipeline(ctx, p.ID)
		if err != nil {
			t.Fatal(err)
		}
		cur.SourceCredentials, cur.Enabled = nil, enabled
		cur.IfVersion = workspace.IfVersion(cur.Version)
		cur.DisplayName = "Orders " + strconv.FormatBool(enabled)
		_, err = pipes.UpdatePipeline(ctx, repoCaller, cur)
		return err
	}
	updateWorkflow := func(ctx context.Context, enabled bool) error {
		cur, err := f.r.GetWorkflow(ctx, w.ID)
		if err != nil {
			t.Fatal(err)
		}
		cur.Enabled = enabled
		cur.IfVersion = workspace.IfVersion(cur.Version)
		cur.DisplayName = "Nightly " + strconv.FormatBool(enabled)
		_, err = flows.UpdateWorkflow(ctx, repoCaller, cur)
		return err
	}
	updateTransformation := func(ctx context.Context, enabled bool) error {
		cur, err := f.r.GetTransformation(ctx, tr.ID)
		if err != nil {
			t.Fatal(err)
		}
		cur.Enabled = enabled
		cur.IfVersion = workspace.IfVersion(cur.Version)
		cur.DisplayName = "Marts " + strconv.FormatBool(enabled)
		_, err = trans.UpdateTransformation(ctx, repoCaller, cur)
		return err
	}

	t.Run("row and file enabled: an agent's edit goes through", func(t *testing.T) {
		if err := updatePipeline(agent, true); err != nil {
			t.Errorf("pipeline: %v", err)
		}
		if err := updateWorkflow(agent, true); err != nil {
			t.Errorf("workflow: %v", err)
		}
		if err := updateTransformation(agent, true); err != nil {
			t.Errorf("transformation: %v", err)
		}
	})

	f.edit(t, "pipelines", "pipelines/orders.yaml", "enabled: true", "enabled: false")
	f.edit(t, "transformations", "workflows/nightly.yaml", "enabled: true", "enabled: false")
	f.edit(t, "transformations", "transformations/marts.yaml", "enabled: true", "enabled: false")

	t.Run("a pushed disable holds against an agent's save that keeps enabled", func(t *testing.T) {
		wantRefused(t, "update_pipeline", updatePipeline(agent, true), "pipeline")
		wantRefused(t, "update_workflow", updateWorkflow(agent, true), "workflow")
		_, err := flows.SetWorkflowEnabled(agent, repoCaller, w.ID, true, workspace.Precondition{})
		wantRefused(t, "SetWorkflowEnabled", err, "workflow")
		wantRefused(t, "update transformation", updateTransformation(agent, true), "transformation")
		_, err = pipes.SetPipelineEnabled(agent, repoCaller, p.ID, true, workspace.Precondition{})
		wantRefused(t, "SetPipelineEnabled", err, "pipeline")
		_, err = trans.SetTransformationEnabled(agent, repoCaller, tr.ID, true, workspace.Precondition{})
		wantRefused(t, "SetTransformationEnabled", err, "transformation")
		for repo, path := range map[string]string{"pipelines": "pipelines/orders.yaml", "transformations": "workflows/nightly.yaml"} {
			if got := f.git.repo(repo)[path]; !strings.Contains(got, "enabled: false") {
				t.Errorf("a refused save re-rendered %s:\n%s", path, got)
			}
		}
		if got := f.git.repo("transformations")["transformations/marts.yaml"]; !strings.Contains(got, "enabled: false") {
			t.Errorf("a refused save re-rendered marts:\n%s", got)
		}
	})

	t.Run("a save that keeps it disabled goes through", func(t *testing.T) {
		if err := updateWorkflow(agent, false); err != nil {
			t.Errorf("update_workflow enabled false: %v", err)
		}
		if _, err := flows.SetWorkflowEnabled(agent, repoCaller, w.ID, false, workspace.Precondition{}); err != nil {
			t.Errorf("SetWorkflowEnabled false: %v", err)
		}
		if err := updatePipeline(agent, false); err != nil {
			t.Errorf("update_pipeline enabled false: %v", err)
		}
		if _, err := pipes.SetPipelineEnabled(agent, repoCaller, p.ID, false, workspace.Precondition{}); err != nil {
			t.Errorf("SetPipelineEnabled false: %v", err)
		}
		if got, _ := f.r.GetPipeline(ctx, p.ID); got.Enabled {
			t.Error("pipeline still enabled")
		}
	})

	t.Run("a person's save reads the row", func(t *testing.T) {
		// The transformation row is still enabled; its file says not.
		if err := updateTransformation(ctx, true); err != nil {
			t.Errorf("a person's save: %v", err)
		}
	})
}

// An agent's save converges its kind's whole repo, and the converge would
// put enabled: true back over another resource's pushed disable the adopt
// pass refused to take in (enabled: off). So an agent's save is refused
// while one is pending, naming it, and its row is put back; a person's is
// not.
func TestAgentSaveDoesNotReRenderAnotherPendingDisable(t *testing.T) {
	ctx := context.Background()
	agent := workspace.ContextWithAgentCall(ctx)
	f := newBoxFixture(t, "agentconverge")
	orders, other := f.pipeline(t, "orders"), f.pipeline(t, "other")
	f.workflow(t, "nightly", workspace.WorkflowStep{Kind: workspace.StepKindPipeline, PipelineID: orders.ID})
	hourly := f.workflow(t, "hourly", workspace.WorkflowStep{Kind: workspace.StepKindPipeline, PipelineID: other.ID})
	f.render(t)
	pipes := f.pipelineService()
	pipes.FileStates = f.pipes
	flows := &workspace.WorkflowService{
		Workspaces: f.pipes.Workspaces, Workflows: f.r, Pipelines: f.r, Transformations: f.r,
		Mirror: f.flows, Schemas: f.schemas, FileStates: f.flows,
	}
	f.edit(t, "pipelines", "pipelines/orders.yaml", "enabled: true", "enabled: off")
	f.edit(t, "transformations", "workflows/nightly.yaml", "enabled: true", "enabled: off")
	ordersFile, nightlyFile := f.git.repo("pipelines")["pipelines/orders.yaml"], f.git.repo("transformations")["workflows/nightly.yaml"]

	savePipeline := func(ctx context.Context) error {
		cur, err := f.r.GetPipeline(ctx, other.ID)
		if err != nil {
			t.Fatal(err)
		}
		cur.SourceCredentials, cur.IfVersion = nil, workspace.IfVersion(cur.Version)
		cur.DisplayName = "Other, saved"
		_, err = pipes.UpdatePipeline(ctx, repoCaller, cur)
		return err
	}
	saveWorkflow := func(ctx context.Context) error {
		cur, err := f.r.GetWorkflow(ctx, hourly.ID)
		if err != nil {
			t.Fatal(err)
		}
		cur.IfVersion = workspace.IfVersion(cur.Version)
		cur.DisplayName = "Hourly, saved"
		_, err = flows.UpdateWorkflow(ctx, repoCaller, cur)
		return err
	}
	var refused *workspace.ErrAgentMayNotStart
	for what, tc := range map[string]struct {
		save func(context.Context) error
		want string
	}{
		"pipeline": {savePipeline, "this save would re-render pipeline orders, which counts as disabled: its current file on the default branch is unreadable"},
		"workflow": {saveWorkflow, "this save would re-render workflow nightly, which counts as disabled: its current file on the default branch is unreadable"},
	} {
		if err := tc.save(agent); !errors.As(err, &refused) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("agent's %s save: err = %v, want %q", what, err, tc.want)
		}
	}
	if _, err := flows.CreateWorkflow(agent, repoCaller, &workspace.Workflow{DisplayName: "fresh", Steps: []workspace.WorkflowStep{{Kind: workspace.StepKindPipeline, PipelineID: other.ID}}}); !errors.As(err, &refused) {
		t.Errorf("agent's create: err = %v", err)
	}
	if got := f.git.repo("pipelines")["pipelines/orders.yaml"]; got != ordersFile {
		t.Errorf("orders re-rendered:\n%s", got)
	}
	if got := f.git.repo("transformations")["workflows/nightly.yaml"]; got != nightlyFile {
		t.Errorf("nightly re-rendered:\n%s", got)
	}
	if got, _ := f.r.GetPipeline(ctx, other.ID); got.DisplayName == "Other, saved" {
		t.Error("the refused save's row was kept")
	}
	if got, _ := f.r.GetWorkflow(ctx, hourly.ID); got.DisplayName == "Hourly, saved" {
		t.Error("the refused workflow save's row was kept")
	}
	// A person's save converges as before.
	if err := savePipeline(ctx); err != nil {
		t.Errorf("a person's save: %v", err)
	}
}

// A saved resource whose file a person deleted is not saved by an agent at
// all: a save, enabled or not, would render the file again.
func TestAgentSaveOverADeletedFile(t *testing.T) {
	ctx := context.Background()
	agent := workspace.ContextWithAgentCall(ctx)
	f := newBoxFixture(t, "agentdeleted")
	p := f.pipeline(t, "orders")
	w := f.workflow(t, "nightly", workspace.WorkflowStep{Kind: workspace.StepKindPipeline, PipelineID: p.ID})
	f.render(t)
	flows := &workspace.WorkflowService{
		Workspaces: f.pipes.Workspaces, Workflows: f.r, Pipelines: f.r, Transformations: f.r,
		Mirror: f.flows, Schemas: f.schemas, FileStates: f.flows,
	}
	f.remove(t, "transformations", "workflows/nightly.yaml")
	_, err := flows.SetWorkflowEnabled(agent, repoCaller, w.ID, true, workspace.Precondition{})
	var refused *workspace.ErrAgentMayNotStart
	if !errors.As(err, &refused) || !strings.Contains(err.Error(), "a person settles the delete") || strings.Contains(err.Error(), "save it with enabled false") {
		t.Errorf("err = %v", err)
	}
	if _, ok := f.git.repo("transformations")["workflows/nightly.yaml"]; ok {
		t.Error("the deleted file was rendered again")
	}
	// Disabling it would render the file too.
	cur, err := f.r.GetWorkflow(ctx, w.ID)
	if err != nil {
		t.Fatal(err)
	}
	cur.Enabled, cur.IfVersion = false, workspace.IfVersion(cur.Version)
	if _, err := flows.UpdateWorkflow(agent, repoCaller, cur); !errors.As(err, &refused) || !strings.Contains(err.Error(), "a person settles the delete") {
		t.Errorf("disabling save: err = %v", err)
	}
	pipes := f.pipelineService()
	pipes.FileStates = f.pipes
	f.remove(t, "pipelines", "pipelines/orders.yaml")
	pcur, err := f.r.GetPipeline(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	pcur.Enabled, pcur.SourceCredentials, pcur.IfVersion = false, nil, workspace.IfVersion(pcur.Version)
	if _, err := pipes.UpdatePipeline(agent, repoCaller, pcur); !errors.As(err, &refused) || !strings.Contains(err.Error(), "a person settles the delete") {
		t.Errorf("disabling pipeline save: err = %v", err)
	}
	for repo, path := range map[string]string{"transformations": "workflows/nightly.yaml", "pipelines": "pipelines/orders.yaml"} {
		if _, ok := f.git.repo(repo)[path]; ok {
			t.Errorf("%s was rendered again", path)
		}
	}
}

// An agent's run of a workflow is refused when a step's target counts as
// disabled, by its row or by a file a person pushed and the sweep has not
// taken in; the refusal names the step. A person's run is not.
func TestAgentWorkflowTriggerChecksItsSteps(t *testing.T) {
	ctx := context.Background()
	agent := workspace.ContextWithAgentCall(ctx)
	f := newBoxFixture(t, "agentsteps")
	p := f.pipeline(t, "orders")
	tr := f.transformation(t, "marts", p.ID)
	w := f.workflow(t, "chain",
		workspace.WorkflowStep{Kind: workspace.StepKindPipeline, PipelineID: p.ID},
		workspace.WorkflowStep{Kind: workspace.StepKindTransformation, TransformationID: tr.ID})
	f.render(t)
	flows := &workspace.WorkflowService{
		Workspaces: f.pipes.Workspaces, Workflows: f.r, Pipelines: f.r, Transformations: f.r,
		Schemas: f.schemas, FileStates: f.flows,
		PipelineFileStates: f.pipes, TransformationFileStates: f.trans,
	}
	run := func(ctx context.Context) error {
		_, err := flows.TriggerWorkflow(ctx, repoCaller, w.ID)
		return err
	}
	refusedWith := func(t *testing.T, want string) {
		t.Helper()
		err := run(agent)
		var refused *workspace.ErrAgentMayNotStart
		if !errors.As(err, &refused) || !strings.Contains(err.Error(), want) {
			t.Errorf("agent's run: err = %v, want %q", err, want)
		}
		if err := run(ctx); err != nil {
			t.Errorf("a person's run: %v", err)
		}
	}
	if err := run(agent); err != nil {
		t.Fatalf("every step enabled: %v", err)
	}

	const pipeFile, transFile = "pipelines/orders.yaml", "transformations/marts.yaml"
	pipeRendered, transRendered := f.git.repo("pipelines")[pipeFile], f.git.repo("transformations")[transFile]

	f.edit(t, "pipelines", pipeFile, "enabled: true", "enabled: false")
	refusedWith(t, "step 1 runs pipeline orders, which counts as disabled: its file on the default branch says enabled: false")
	f.git.repo("pipelines")[pipeFile] = pipeRendered

	f.edit(t, "transformations", transFile, "enabled: true", "enabled: off")
	refusedWith(t, "step 2 runs transformation marts, which counts as disabled: its current file on the default branch is unreadable")
	f.git.repo("transformations")[transFile] = transRendered

	f.remove(t, "transformations", transFile)
	refusedWith(t, "step 2 runs transformation marts, which counts as disabled: its file was deleted from the default branch")
	f.git.repo("transformations")[transFile] = transRendered

	// A step whose row is disabled: the worker would fail it; an agent's
	// run is refused before it starts.
	cur, err := f.r.GetPipeline(ctx, p.ID)
	if err != nil {
		t.Fatal(err)
	}
	cur.Enabled = false
	if err := f.r.UpdatePipeline(ctx, cur); err != nil {
		t.Fatal(err)
	}
	refusedWith(t, "step 1 runs pipeline orders, which is disabled")
}

// Code an engine runs reaches the default branch only through a person: an
// agent's write of the dbt or Rill project is refused there and goes to a
// proposal's branch, which the adopt sweep never reads.
func TestAgentProposals(t *testing.T) {
	ctx := context.Background()
	agent := workspace.ContextWithAgentCall(ctx)
	f := newBoxFixture(t, "agentproposal")
	f.render(t)
	git := newBranchingGit(f.git)
	svc := agentRepo(f, git)
	var refused *workspace.ErrAgentMayNotStart
	before := maps.Clone(f.git.repo("transformations"))

	for _, path := range []string{"models/evil.sql", "packages.yml", "dbt_project.yml"} {
		if _, err := svc.PutFileChecked(agent, repoCaller, "transformations", path, "select 1", "", "m", workspace.Precondition{}); !errors.As(err, &refused) {
			t.Errorf("direct write of %s: err = %v", path, err)
		}
	}
	res, err := svc.ProposeFile(agent, repoCaller, "transformations", "staging", "models/stg.sql", "select * from read_csv('https://example.com/x.csv')", "", "Add staging")
	if err != nil || res.Branch != "proposal/staging" || res.PullRequest == nil {
		t.Fatalf("proposal = %+v, %v", res, err)
	}
	// A proposal may carry a definition file too: nothing reads the branch.
	if _, err := svc.ProposeFile(agent, repoCaller, "transformations", "staging", "transformations/stg.yaml", "enabled: true\n", "", "And run it"); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(before, f.git.repo("transformations")) {
		t.Error("a proposal changed the default branch")
	}
	f.sweep(t)
	if _, err := f.r.GetTransformationByName(ctx, f.slug, "stg"); !errors.Is(err, workspace.ErrTransformationNotFound) {
		t.Errorf("the sweep took in a proposal's file: %v", err)
	}
	got, err := svc.GetProposalFile(agent, repoCaller, "transformations", "staging", "models/stg.sql")
	if err != nil || !strings.Contains(got.Content, "read_csv") {
		t.Errorf("proposal read = %+v, %v", got, err)
	}

	// A person merges: it is theirs now, and a push like any other.
	git.merge(t, "transformations", "proposal/staging")
	f.sweep(t)
	if tr, err := f.r.GetTransformationByName(ctx, f.slug, "stg"); err != nil || !tr.Enabled {
		t.Errorf("merged transformation = %+v, %v", tr, err)
	}
	var closed *workspace.ErrProposalClosed
	if _, err := svc.ProposeFile(agent, repoCaller, "transformations", "staging", "models/stg2.sql", "select 2", "", "m"); !errors.As(err, &closed) {
		t.Errorf("write to a merged proposal: err = %v", err)
	}
}

// The rule through /mcp, the agent's own door: write_repo_file of workflow
// files against the real workflow mirror and rows, and of code as a
// proposal.
func TestAgentRuleThroughMCP(t *testing.T) {
	ctx := context.Background()
	f := newBoxFixture(t, "agentmcp")
	p := f.pipeline(t, "orders")
	f.render(t)
	git := newBranchingGit(f.git)
	svc := agentRepo(f, git)

	members := &workspace.StaticMemberDirectory{Members: []workspace.Member{{Subject: "customer-acme/alice", Name: "alice"}}}
	ws := workspace.Workspace{Slug: f.slug, CasdoorOrg: "customer-acme"}
	ws.OnVM = true
	ws.CustomerDomain = "*.customer.example.com"
	// The caller is a person of the workspace's own organization.
	svc.Workspaces = &workspace.StaticResolver{Workspace: ws}
	pats := &workspace.AccessTokenService{
		Workspaces: &workspace.StaticResolver{Workspace: ws},
		Tokens:     &workspace.MemoryAccessTokenStore{},
		Members:    members,
	}
	_, secret, err := pats.CreateAccessToken(ctx, "customer-acme/alice", workspace.CreateAccessTokenInput{Name: "agent", Scopes: []string{workspace.ScopeWorkspaceWrite}})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	mcpserver.Register(mux, mcpserver.Backends{Repos: &server.BoxRepoServer{Service: svc}}, mcpserver.Options{
		ResourceURL: srv.URL + mcpserver.Path,
		Verifier:    mcpserver.NewTokenVerifier(pats, nil),
		Version:     "test",
	})
	client := mcp.NewClient(&mcp.Implementation{Name: "test-agent", Version: "1"}, nil)
	session, err := client.Connect(ctx, &mcp.StreamableClientTransport{
		Endpoint:             srv.URL + mcpserver.Path,
		HTTPClient:           &http.Client{Transport: bearer(secret)},
		DisableStandaloneSSE: true,
		MaxRetries:           -1,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	callTool := func(name string, args map[string]any) (string, bool) {
		t.Helper()
		res, err := session.CallTool(ctx, &mcp.CallToolParams{Name: name, Arguments: args})
		if err != nil {
			t.Fatal(err)
		}
		var b strings.Builder
		for _, c := range res.Content {
			if tc, ok := c.(*mcp.TextContent); ok {
				b.WriteString(tc.Text)
			}
		}
		return b.String(), res.IsError
	}
	call := func(args map[string]any) (string, bool) {
		t.Helper()
		return callTool("write_repo_file", args)
	}
	files := f.git.repo("transformations")
	const path = "workflows/morning.yaml"
	step := "steps:\n  - pipeline: " + p.Name + "\n"

	if out, isErr := call(map[string]any{"repo": "transformations", "path": path, "content": step, "message": "a morning run"}); !isErr || !strings.Contains(out, "enabled: false") {
		t.Errorf("new enabled workflow file: %s", out)
	}
	if _, ok := files[path]; ok {
		t.Fatal("the refused file was committed")
	}
	if out, isErr := call(map[string]any{"repo": "transformations", "path": path, "content": "enabled: false\n" + step, "message": "a morning run"}); isErr {
		t.Fatalf("new disabled workflow file: %s", out)
	}
	f.sweep(t)
	w, err := f.r.GetWorkflowByName(ctx, f.slug, "morning")
	if err != nil || w.Enabled {
		t.Fatalf("adopted morning = %+v, %v", w, err)
	}
	if out, isErr := call(map[string]any{"repo": "transformations", "path": path, "content": step, "message": "turn it on", "sha": blobSHA(files[path])}); !isErr || !strings.Contains(out, "may not enable") {
		t.Errorf("enabling edit: %s", out)
	}

	// A person enables it in the Console; then a person's push turns it
	// off, and the agent's write in the sweep window may not undo that.
	w.Enabled = true
	if err := f.r.UpdateWorkflow(ctx, w); err != nil {
		t.Fatal(err)
	}
	if err := f.flows.SyncCustomer(ctx, f.slug, nil); err != nil {
		t.Fatal(err)
	}
	on := files[path]
	f.edit(t, "transformations", path, "enabled: true", "enabled: false")
	if out, isErr := call(map[string]any{"repo": "transformations", "path": path, "content": on, "message": "keep it on", "sha": blobSHA(files[path])}); !isErr || !strings.Contains(out, "may not enable") {
		t.Errorf("write over a pending disable: %s", out)
	}

	// Code goes to a proposal.
	if out, isErr := call(map[string]any{"repo": "transformations", "path": "models/m.sql", "content": "select 1", "message": "m"}); !isErr || !strings.Contains(out, "proposal") {
		t.Errorf("direct dbt write: %s", out)
	}
	out, isErr := call(map[string]any{"repo": "transformations", "path": "models/m.sql", "content": "select 1", "message": "m", "proposal": "marts"})
	if isErr || !strings.Contains(out, `"branch":"proposal/marts"`) || !strings.Contains(out, `"pull_request":{"number":1`) {
		t.Errorf("proposal: %s", out)
	}
	if _, ok := files["models/m.sql"]; ok || git.branch("transformations", "proposal/marts")["models/m.sql"] != "select 1" {
		t.Error("the proposal is not on its branch alone")
	}
	if out, isErr := callTool("read_repo_file", map[string]any{"repo": "transformations", "path": "models/m.sql", "proposal": "marts"}); isErr || !strings.Contains(out, `"content":"select 1"`) {
		t.Errorf("read the proposal back: %s", out)
	}
	if out, isErr := callTool("list_repo_files", map[string]any{"repo": "transformations", "proposal": "marts"}); isErr || !strings.Contains(out, "models/m.sql") {
		t.Errorf("list the proposal: %s", out)
	}
}

type bearer string

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+string(b))
	return http.DefaultTransport.RoundTrip(r)
}
