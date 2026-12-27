package workspace_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// branchRepoClient is fakeRepoClient with branches and pull requests, the
// RepoBranchClient a proposal needs.
type branchRepoClient struct {
	fakeRepoClient
	mu       sync.Mutex
	branches map[string]map[string]string // branch → path → content
	prs      []*workspace.PullRequest
	prHeads  []string
	messages []string
	failOpen error
}

func newBranchRepoClient() *branchRepoClient {
	return &branchRepoClient{branches: map[string]map[string]string{}}
}

func (c *branchRepoClient) ListTreeAt(_ context.Context, _, ref string) ([]workspace.RepoFileEntry, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []workspace.RepoFileEntry
	for p, content := range c.branches[ref] {
		out = append(out, workspace.RepoFileEntry{Path: p, SHA: "sha-" + content})
	}
	return out, nil
}

func (c *branchRepoClient) GetContentsAt(_ context.Context, _, path, ref string) (string, string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	content, ok := c.branches[ref][path]
	if !ok {
		return "", "", workspace.ErrRepoFileNotFound
	}
	return content, "sha-" + content, nil
}

func (c *branchRepoClient) BranchExists(_ context.Context, _, branch string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.branches[branch]
	return ok, nil
}

func (c *branchRepoClient) PutContentsOnBranch(_ context.Context, _, path, content, _, message string, _ *workspace.CommitAuthor, branch string, newBranch bool) (workspace.RepoPutResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, exists := c.branches[branch]
	if newBranch == exists {
		return workspace.RepoPutResult{}, errors.New("new branch asked for an existing one, or the other way round")
	}
	if newBranch {
		c.branches[branch] = map[string]string{}
	}
	c.branches[branch][path] = content
	c.messages = append(c.messages, message)
	return workspace.RepoPutResult{SHA: "sha-" + content, CommitSHA: "commit-" + content}, nil
}

func (c *branchRepoClient) PullRequestFor(_ context.Context, _, branch string) (*workspace.PullRequest, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := len(c.prs) - 1; i >= 0; i-- {
		if c.prHeads[i] == branch {
			pr := *c.prs[i]
			return &pr, nil
		}
	}
	return nil, nil
}

func (c *branchRepoClient) OpenPullRequest(_ context.Context, _, branch, title, _ string) (*workspace.PullRequest, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failOpen != nil {
		return nil, c.failOpen
	}
	pr := &workspace.PullRequest{Number: int64(len(c.prs) + 1), URL: "https://git.example.test/pulls/" + title, Open: true}
	c.prs = append(c.prs, pr)
	c.prHeads = append(c.prHeads, branch)
	return pr, nil
}

func proposalService(client *branchRepoClient) *workspace.BoxRepoService {
	store := &fakeCredStore{cred: &workspace.BoxGitCredential{Username: "fairtier-admin", Token: "tok"}}
	return &workspace.BoxRepoService{
		Workspaces: &mockCustomerReader{getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
			return boxCustomer(), nil
		}},
		Credentials: store,
		NewClient:   func(string, string, string) workspace.RepoFileClient { return client },
		Logger:      slog.Default(),
	}
}

// A proposal's commits go to proposal/<name>, its first write creates the
// branch and opens one pull request, later writes add to it, and a merged
// or closed proposal takes no more. Nothing reaches the default branch.
func TestBoxRepoService_ProposeFile(t *testing.T) {
	client := newBranchRepoClient()
	svc := proposalService(client)
	agent := workspace.ContextWithAgentCall(context.Background())

	res, err := svc.ProposeFile(agent, "u1", "rill", "orders-dashboard", "dashboards/orders.yaml", "a", "", "Add the orders dashboard")
	if err != nil {
		t.Fatal(err)
	}
	if res.Branch != "proposal/orders-dashboard" || res.PullRequest == nil || res.PullRequest.Number != 1 || res.SHA != "sha-a" {
		t.Fatalf("first write = %+v", res)
	}
	res, err = svc.ProposeFile(agent, "u1", "rill", "orders-dashboard", "metrics/orders.yaml", "b", "", "Add its metrics view")
	if err != nil {
		t.Fatal(err)
	}
	if res.PullRequest == nil || res.PullRequest.Number != 1 || len(client.prs) != 1 {
		t.Errorf("second write opened another pull request: %+v, %d", res.PullRequest, len(client.prs))
	}
	if client.putSHA != "" || client.putAuthor != nil {
		t.Error("a proposal wrote to the default branch")
	}
	for _, m := range client.messages {
		if !strings.Contains(m, workspace.AuditTrailerVia+": ") {
			t.Errorf("commit message without the audit trailer: %q", m)
		}
	}

	got, err := svc.GetProposalFile(agent, "u1", "rill", "orders-dashboard", "metrics/orders.yaml")
	if err != nil || got.Content != "b" || got.SHA != "sha-b" {
		t.Errorf("proposal read = %+v, %v", got, err)
	}
	files, err := svc.ListProposalFiles(agent, "u1", "rill", "orders-dashboard")
	if err != nil || len(files) != 2 {
		t.Errorf("proposal files = %v, %v", files, err)
	}

	client.prs[0].Open = false // a person merged it
	_, err = svc.ProposeFile(agent, "u1", "rill", "orders-dashboard", "dashboards/orders.yaml", "c", "sha-a", "More")
	var closed *workspace.ErrProposalClosed
	if !errors.As(err, &closed) || closed.Number != 1 {
		t.Errorf("write to a merged proposal: err = %v", err)
	}

	for name, tc := range map[string]struct{ repo, proposal string }{
		"the pipelines repo":      {"pipelines", "x"},
		"a name that is no label": {"rill", "Orders Dashboard"},
		"a name with a slash":     {"rill", "a/b"},
	} {
		var invalid *workspace.ErrInvalidSourceConfig
		if _, err := svc.ProposeFile(agent, "u1", tc.repo, tc.proposal, "models/m.sql", "x", "", "m"); !errors.As(err, &invalid) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

// A pull request that could not be opened leaves the commit on its branch;
// the next write to the proposal opens it.
func TestBoxRepoService_ProposeFileOpensItsPullRequestLater(t *testing.T) {
	client := newBranchRepoClient()
	client.failOpen = errors.New("gitea away")
	svc := proposalService(client)
	res, err := svc.ProposeFile(context.Background(), "u1", "transformations", "staging", "models/stg.sql", "a", "", "m")
	if err != nil || res.PullRequest != nil || res.Branch != "proposal/staging" {
		t.Fatalf("write while pull requests fail = %+v, %v", res, err)
	}
	client.failOpen = nil
	res, err = svc.ProposeFile(context.Background(), "u1", "transformations", "staging", "models/stg2.sql", "b", "", "m")
	if err != nil || res.PullRequest == nil || res.PullRequest.Number != 1 {
		t.Fatalf("next write = %+v, %v", res, err)
	}
}

// An agent's run of a pipeline or workflow is read and queued under the
// saves hold: a disable that holds it is seen, never run past.
func TestAgentTriggerWaitsForTheSavesHold(t *testing.T) {
	schemas := &workspace.TransformationSchemas{}
	var mu sync.Mutex
	enabled := true
	created := 0
	svc := &workspace.PipelineService{
		Workspaces: acmeCustomerReader(),
		Pipelines: &mockPipelineRepo{
			getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
				mu.Lock()
				defer mu.Unlock()
				return &workspace.Pipeline{ID: "pipe-1", CustomerSlug: "acme", Enabled: enabled, SourceConfig: json.RawMessage(`{}`)}, nil
			},
			createPipelineRunFn: func(context.Context, *workspace.PipelineRun) error {
				created++
				return nil
			},
		},
		Schemas: schemas,
		Logger:  slog.Default(),
	}
	agent := workspace.ContextWithAgentCall(context.Background())

	_, unlock := schemas.HoldSaves(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := svc.TriggerPipeline(agent, "user-1", "pipe-1")
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("the agent's trigger ran during a held save: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	mu.Lock()
	enabled = false // the held save disables it
	mu.Unlock()
	unlock()
	var refused *workspace.ErrAgentMayNotStart
	if err := <-done; !errors.As(err, &refused) || created != 0 {
		t.Errorf("after the disable: err = %v, runs created %d", err, created)
	}
	// A person's Run-now takes no hold and runs a disabled pipeline once.
	_, unlock = schemas.HoldSaves(context.Background())
	defer unlock()
	if _, err := svc.TriggerPipeline(context.Background(), "user-1", "pipe-1"); err != nil || created != 1 {
		t.Errorf("person's run: %v, runs created %d", err, created)
	}
}

func TestAgentTransformationTriggerWaitsForTheSavesHold(t *testing.T) {
	schemas := &workspace.TransformationSchemas{}
	var mu sync.Mutex
	enabled := true
	created := 0
	svc := &workspace.TransformationService{
		Workspaces: acmeCustomerReader(),
		Transformations: &mockTransformationRepo{
			getTransformationFn: func(context.Context, workspace.TransformationID) (*workspace.Transformation, error) {
				mu.Lock()
				defer mu.Unlock()
				return &workspace.Transformation{ID: "tr-1", CustomerSlug: "acme", Enabled: enabled}, nil
			},
			createTransformationRunFn: func(context.Context, *workspace.TransformationRun) error {
				created++
				return nil
			},
		},
		Schemas: schemas,
		Logger:  slog.Default(),
	}
	agent := workspace.ContextWithAgentCall(context.Background())

	_, unlock := schemas.HoldSaves(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := svc.TriggerTransformation(agent, "user-1", "tr-1")
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("the agent's trigger ran during a held save: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	mu.Lock()
	enabled = false
	mu.Unlock()
	unlock()
	if err := <-done; !errors.Is(err, workspace.ErrTransformationDisabled) || created != 0 {
		t.Errorf("after the disable: err = %v, runs created %d", err, created)
	}
}

// No MCP tool creates or updates a transformation, but the service holds
// an agent to the rule anyway: created disabled, never enabled by it, never
// pointed at other code.
func TestTransformationService_AgentStartsNoDataFlow(t *testing.T) {
	var saved *workspace.Transformation
	existing := &workspace.Transformation{ID: "tf-1", CustomerSlug: "acme", Name: "nightly", RepoRef: "main"}
	svc := &workspace.TransformationService{
		Workspaces: acmeCustomerReader(),
		Transformations: &mockTransformationRepo{
			createTransformationFn: func(_ context.Context, tr *workspace.Transformation) error { saved = tr; return nil },
			getTransformationFn: func(context.Context, workspace.TransformationID) (*workspace.Transformation, error) {
				c := *existing
				return &c, nil
			},
			updateTransformationFn: func(_ context.Context, tr *workspace.Transformation) error { saved = tr; return nil },
		},
		Logger: slog.Default(),
	}
	agent := workspace.ContextWithAgentCall(context.Background())
	var refused *workspace.ErrAgentMayNotStart

	if _, err := svc.CreateTransformation(agent, "user-1", &workspace.Transformation{Name: "a"}); err != nil || saved.Enabled {
		t.Fatalf("agent create: %v, enabled %v", err, saved != nil && saved.Enabled)
	}
	if _, err := svc.CreateTransformation(context.Background(), "user-1", &workspace.Transformation{Name: "p"}); err != nil || !saved.Enabled {
		t.Fatalf("person's create: %v, enabled %v (want true)", err, saved != nil && saved.Enabled)
	}
	if _, err := svc.CreateTransformation(context.Background(), "user-1", &workspace.Transformation{Name: "q", CreateDisabled: true}); err != nil || saved.Enabled {
		t.Fatalf("person's create asked disabled: %v, enabled %v (want false)", err, saved != nil && saved.Enabled)
	}
	for _, tr := range []workspace.Transformation{{Name: "b", RepoRef: "proposal/x"}, {Name: "c", RepoURL: "https://git.example.test/x.git"}} {
		if _, err := svc.CreateTransformation(agent, "user-1", &tr); !errors.As(err, &refused) {
			t.Errorf("agent create with other code %+v: err = %v", tr, err)
		}
	}
	for name, upd := range map[string]workspace.Transformation{
		"enables":     {ID: "tf-1", Name: "nightly", Enabled: true},
		"another ref": {ID: "tf-1", Name: "nightly", RepoRef: "proposal/x"},
		"another url": {ID: "tf-1", Name: "nightly", RepoURL: "https://git.example.test/x.git"},
	} {
		if _, err := svc.UpdateTransformation(agent, "user-1", &upd); !errors.As(err, &refused) {
			t.Errorf("agent update that %s: err = %v", name, err)
		}
	}
	if _, err := svc.UpdateTransformation(agent, "user-1", &workspace.Transformation{ID: "tf-1", Name: "nightly", Schedule: "0 3 * * *"}); err != nil {
		t.Errorf("agent edit of a disabled one, kept disabled: %v", err)
	}
	if _, err := svc.UpdateTransformation(context.Background(), "user-1", &workspace.Transformation{ID: "tf-1", Name: "nightly", Enabled: true, RepoRef: "dev"}); err != nil {
		t.Errorf("person's update: %v", err)
	}
}
