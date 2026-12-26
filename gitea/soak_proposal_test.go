package gitea_test

// A proposal's pull request found in a real Gitea whose page size is not
// the one asked for: scripts/gitea-soak.sh sets MAX_RESPONSE_ITEMS to 3, so
// limit=50 gets three a page, and the proposal's pull request is pages
// down. Skips without GITEA_SOAK_URL/GITEA_SOAK_TOKEN, like the other soaks.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"

	"github.com/fairtier/workspace-api/gitea"
)

func TestGiteaSoak_PullRequestFor(t *testing.T) {
	baseURL := os.Getenv("GITEA_SOAK_URL")
	token := os.Getenv("GITEA_SOAK_TOKEN")
	if baseURL == "" || token == "" {
		t.Skip("GITEA_SOAK_URL / GITEA_SOAK_TOKEN not set — run scripts/gitea-soak.sh")
	}
	ctx := context.Background()
	const repo = "rill"
	soakGitea(t, baseURL, token, repo)
	c := &gitea.Client{BaseURL: baseURL, Username: gitea.Owner, Token: token}

	api := func(method, path string, body any) {
		t.Helper()
		payload, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, method, baseURL+"/api/v1/repos/"+gitea.Owner+"/"+repo+path, bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		req.SetBasicAuth(gitea.Owner, token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode >= 300 {
			t.Fatalf("gitea %s %s: status %d", method, path, resp.StatusCode)
		}
	}
	branch := func(name string) {
		t.Helper()
		if _, err := c.PutContentsOnBranch(ctx, repo, name+".txt", "x", "", "add", nil, name, true); err != nil {
			t.Fatalf("branch %s: %v", name, err)
		}
	}
	open := func(head, base string) int64 {
		t.Helper()
		var pr struct {
			Number int64 `json:"number"`
		}
		payload, _ := json.Marshal(map[string]string{"head": head, "base": base, "title": head})
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/api/v1/repos/"+gitea.Owner+"/"+repo+"/pulls", bytes.NewReader(payload))
		req.SetBasicAuth(gitea.Owner, token)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("open %s → %s: status %d", head, base, resp.StatusCode)
		}
		if err := json.NewDecoder(resp.Body).Decode(&pr); err != nil {
			t.Fatal(err)
		}
		return pr.Number
	}
	closePR := func(n int64) {
		api(http.MethodPatch, fmt.Sprintf("/pulls/%d", n), map[string]string{"state": "closed"})
	}

	// The oldest pull request is the proposal's, opened through the client
	// as a write does; seven more follow it, so it is on the third page.
	branch("proposal/live")
	live, err := c.OpenPullRequest(ctx, repo, "proposal/live", "Proposal live", "")
	if err != nil {
		t.Fatal(err)
	}
	branch("dev")
	branch("proposal/x")
	closedX := open("proposal/x", "main")
	closePR(closedX)
	openX := open("proposal/x", "dev") // open, but not into the default branch
	for i := range 5 {
		name := fmt.Sprintf("other/%d", i)
		branch(name)
		closePR(open(name, "main"))
	}

	if pr, err := c.PullRequestFor(ctx, repo, "proposal/live"); err != nil || pr == nil || pr.Number != live.Number || !pr.Open {
		t.Errorf("live = %+v, %v; want #%d open", pr, err, live.Number)
	}
	if pr, err := c.PullRequestFor(ctx, repo, "proposal/x"); err != nil || pr == nil || pr.Number != closedX || pr.Open {
		t.Errorf("x = %+v, %v; want the closed #%d into main, not the open #%d into dev", pr, err, closedX, openX)
	}
	if pr, err := c.PullRequestFor(ctx, repo, "proposal/none"); err != nil || pr != nil {
		t.Errorf("none = %+v, %v", pr, err)
	}
}
