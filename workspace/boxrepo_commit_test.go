package workspace_test

import (
	"context"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

// committingRepoClient is a Gitea that reports the commit a write made.
type committingRepoClient struct {
	fakeRepoClient
}

func (c *committingRepoClient) PutContentsCommit(_ context.Context, _, _, _, _, _ string, _ *workspace.CommitAuthor) (workspace.RepoPutResult, error) {
	return workspace.RepoPutResult{SHA: "blob2", CommitSHA: "commit2"}, nil
}

// failingRepoClient is a Gitea whose writes fail.
type failingRepoClient struct{ committingRepoClient }

func (*failingRepoClient) PutContentsCommit(context.Context, string, string, string, string, string, *workspace.CommitAuthor) (workspace.RepoPutResult, error) {
	return workspace.RepoPutResult{}, workspace.ErrRepoFileChanged
}

type recordingObserver struct {
	before []string
	after  []string
}

func (o *recordingObserver) BeforeRepoWrite(_ context.Context, repo, path string) func(string) {
	o.before = append(o.before, repo+"/"+path)
	return func(sha string) { o.after = append(o.after, sha) }
}

func committingService(store workspace.BoxGitCredentialStore) *workspace.BoxRepoService {
	svc := boxRepoService(boxCustomer(), store, &fakeRepoClient{})
	svc.NewClient = func(string, string, string) workspace.RepoFileClient { return &committingRepoClient{} }
	return svc
}

func TestPutFileCommit(t *testing.T) {
	store := &fakeCredStore{cred: &workspace.BoxGitCredential{Username: "u", Token: "t"}}

	t.Run("reports the commit and tells the observer", func(t *testing.T) {
		svc := committingService(store)
		obs := &recordingObserver{}
		svc.WriteObserver = obs
		res, err := svc.PutFileCommit(context.Background(), "u1", "rill", "metrics/m.yaml", "x", "old", "")
		if err != nil {
			t.Fatal(err)
		}
		if res != (workspace.RepoPutResult{SHA: "blob2", CommitSHA: "commit2"}) {
			t.Fatalf("got %+v", res)
		}
		if len(obs.before) != 1 || obs.before[0] != "rill/metrics/m.yaml" || len(obs.after) != 1 || obs.after[0] != "blob2" {
			t.Fatalf("observer saw before=%v after=%v", obs.before, obs.after)
		}
	})

	t.Run("a client without commits still saves", func(t *testing.T) {
		svc := boxRepoService(boxCustomer(), store, &fakeRepoClient{putSHA: "blob3"})
		res, err := svc.PutFileCommit(context.Background(), "u1", "rill", "metrics/m.yaml", "x", "old", "")
		if err != nil {
			t.Fatal(err)
		}
		if res.SHA != "blob3" || res.CommitSHA != "" {
			t.Fatalf("got %+v", res)
		}
	})

	t.Run("an invalid path never reaches the observer", func(t *testing.T) {
		svc := committingService(store)
		obs := &recordingObserver{}
		svc.WriteObserver = obs
		if _, err := svc.PutFileCommit(context.Background(), "u1", "rill", ".env", "x", "", ""); err == nil {
			t.Fatal("want a path error")
		}
		if len(obs.before) != 0 {
			t.Fatal("observer called for a refused write")
		}
	})

	t.Run("a failed commit tells the observer with an empty sha", func(t *testing.T) {
		svc := boxRepoService(boxCustomer(), store, &fakeRepoClient{})
		svc.NewClient = func(string, string, string) workspace.RepoFileClient { return &failingRepoClient{} }
		obs := &recordingObserver{}
		svc.WriteObserver = obs
		if _, err := svc.PutFileCommit(context.Background(), "u1", "rill", "metrics/m.yaml", "x", "old", ""); err == nil {
			t.Fatal("want the commit error")
		}
		if len(obs.after) != 1 || obs.after[0] != "" {
			t.Fatalf("after saw %v", obs.after)
		}
	})
}
