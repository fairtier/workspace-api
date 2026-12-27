package gitea

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/fairtier/workspace-api/workspace"
)

// The push webhooks and the reads that list a push's commits
// (workspace/git_push.go), as an admin collaborator of the repository: a
// repo admin may manage its hooks, and any reader may list its commits and
// its activity feed.

// NewHookClient is NewClient behind the webhook interface.
func NewHookClient(baseURL, username, token string) workspace.RepoHookClient {
	return &Client{BaseURL: baseURL, Username: username, Token: token}
}

// NewPushHistoryClient is NewClient behind the push-history interface.
func NewPushHistoryClient(baseURL, username, token string) workspace.RepoPushHistoryClient {
	return &Client{BaseURL: baseURL, Username: username, Token: token}
}

type hookResponse struct {
	ID           int64             `json:"id"`
	Type         string            `json:"type"`
	Config       map[string]string `json:"config"`
	Events       []string          `json:"events"`
	Active       bool              `json:"active"`
	BranchFilter string            `json:"branch_filter"`
}

// hookPagesMax bounds a hook listing (50 a page): a repository with more
// webhooks than that is not one this workspace keeps.
const hookPagesMax = 20

// ListHooks lists the repository's webhooks, every page.
func (c *Client) ListHooks(ctx context.Context, repo string) ([]workspace.RepoHook, error) {
	var out []workspace.RepoHook
	for page := 1; page <= hookPagesMax; page++ {
		var hooks []hookResponse
		path := fmt.Sprintf("/api/v1/repos/%s/%s/hooks?page=%d&limit=50", Owner, url.PathEscape(repo), page)
		h, err := c.doHeader(ctx, http.MethodGet, path, nil, &hooks)
		if isNotFound(err) {
			return nil, fmt.Errorf("%w: %w", workspace.ErrGitRepoNotFound, err)
		}
		if err != nil {
			return nil, err
		}
		for _, hk := range hooks {
			out = append(out, workspace.RepoHook{
				ID: hk.ID, URL: hk.Config["url"], Active: hk.Active, Events: hk.Events, ContentType: hk.Config["content_type"], BranchFilter: hk.BranchFilter,
			})
		}
		if len(hooks) == 0 || !hasNextPage(h) {
			return out, nil
		}
	}
	return nil, fmt.Errorf("gitea lists more than %d pages of webhooks on %s", hookPagesMax, repo)
}

type createHookRequest struct {
	Type         string            `json:"type"`
	Config       map[string]string `json:"config"`
	Events       []string          `json:"events"`
	BranchFilter string            `json:"branch_filter"`
	Active       bool              `json:"active"`
}

// CreatePushHook makes an active JSON push webhook for every branch.
func (c *Client) CreatePushHook(ctx context.Context, repo, hookURL, secret string) (int64, error) {
	body := createHookRequest{
		Type:         "gitea",
		Config:       map[string]string{"url": hookURL, "content_type": "json", "http_method": "post", "secret": secret},
		Events:       []string{"push"},
		BranchFilter: "*",
		Active:       true,
	}
	var hk hookResponse
	path := fmt.Sprintf("/api/v1/repos/%s/%s/hooks", Owner, url.PathEscape(repo))
	if err := c.do(ctx, http.MethodPost, path, body, &hk); err != nil {
		return 0, err
	}
	if hk.ID == 0 {
		return 0, fmt.Errorf("gitea created a webhook on %s without an id", repo)
	}
	return hk.ID, nil
}

type editHookRequest struct {
	Config       map[string]string `json:"config"`
	Events       []string          `json:"events"`
	BranchFilter string            `json:"branch_filter"`
	Active       bool              `json:"active"`
}

// ActivatePushHook sets the hook back to an active JSON push webhook for
// every branch. Its secret is untouched: Gitea's edit does not change one.
func (c *Client) ActivatePushHook(ctx context.Context, repo string, id int64, hookURL string) error {
	body := editHookRequest{
		Config:       map[string]string{"url": hookURL, "content_type": "json", "http_method": "post"},
		Events:       []string{"push"},
		BranchFilter: "*",
		Active:       true,
	}
	path := fmt.Sprintf("/api/v1/repos/%s/%s/hooks/%d", Owner, url.PathEscape(repo), id)
	return c.do(ctx, http.MethodPatch, path, body, nil)
}

// DeleteHook removes one webhook; one already gone is not an error.
func (c *Client) DeleteHook(ctx context.Context, repo string, id int64) error {
	path := fmt.Sprintf("/api/v1/repos/%s/%s/hooks/%d", Owner, url.PathEscape(repo), id)
	if err := c.do(ctx, http.MethodDelete, path, nil, nil); err != nil && !isNotFound(err) {
		return err
	}
	return nil
}

// CommitExists reports whether repo has the commit: Gitea answers 404 for
// one it does not (gone after a force-push and git's gc).
func (c *Client) CommitExists(ctx context.Context, repo, sha string) (bool, error) {
	path := fmt.Sprintf("/api/v1/repos/%s/%s/git/commits/%s?stat=false&verification=false&files=false",
		Owner, url.PathEscape(repo), url.PathEscape(sha))
	var commit struct {
		SHA string `json:"sha"`
	}
	err := c.do(ctx, http.MethodGet, path, nil, &commit)
	switch {
	case isNotFound(err):
		return false, nil
	case err != nil:
		return false, err
	}
	return true, nil
}

// ListCommitRange lists one page of the commits reachable from head and not
// from base (the commits API's sha and not), newest first.
func (c *Client) ListCommitRange(ctx context.Context, repo, head, base string, page, limit int) ([]string, bool, error) {
	q := url.Values{}
	q.Set("sha", head)
	if base != "" {
		q.Set("not", base)
	}
	q.Set("page", fmt.Sprint(page))
	q.Set("limit", fmt.Sprint(limit))
	q.Set("stat", "false")
	q.Set("verification", "false")
	q.Set("files", "false")
	var items []commitListItem
	path := fmt.Sprintf("/api/v1/repos/%s/%s/commits?%s", Owner, url.PathEscape(repo), q.Encode())
	h, err := c.doHeader(ctx, http.MethodGet, path, nil, &items)
	if err != nil {
		return nil, false, err
	}
	shas := make([]string, 0, len(items))
	for _, it := range items {
		shas = append(shas, it.SHA)
	}
	return shas, len(items) > 0 && hasNextPage(h), nil
}

type activityResponse struct {
	OpType  string `json:"op_type"`
	RefName string `json:"ref_name"`
	ActUser *struct {
		ID    int64  `json:"id"`
		Login string `json:"login"`
	} `json:"act_user"`
	Content string `json:"content"`
}

// pushContent is a commit_repo entry's content: Gitea's PushCommits.
type pushContent struct {
	Commits []struct {
		Sha1 string `json:"Sha1"`
	} `json:"Commits"`
	HeadCommit *struct {
		Sha1 string `json:"Sha1"`
	} `json:"HeadCommit"`
	// CompareURL is "<owner>/<repo>/compare/<before>...<after>".
	CompareURL string `json:"CompareURL"`
}

// ListRepoActivity reads one page of the repository's activity feed. A
// user who keeps their activity private is left out of it for a caller
// who is not a site admin.
func (c *Client) ListRepoActivity(ctx context.Context, repo string, page, limit int) ([]workspace.RepoActivity, error) {
	var items []activityResponse
	path := fmt.Sprintf("/api/v1/repos/%s/%s/activities/feeds?page=%d&limit=%d", Owner, url.PathEscape(repo), page, limit)
	if err := c.do(ctx, http.MethodGet, path, nil, &items); err != nil {
		return nil, err
	}
	out := make([]workspace.RepoActivity, 0, len(items))
	for _, it := range items {
		out = append(out, it.activity())
	}
	return out, nil
}

// activity is the entry as the workspace reads it: a push's content gives
// its range and the commits it lists, head first.
func (it activityResponse) activity() workspace.RepoActivity {
	a := workspace.RepoActivity{OpType: it.OpType, RefName: it.RefName}
	if it.ActUser != nil {
		a.ActorID, a.ActorLogin = it.ActUser.ID, it.ActUser.Login
	}
	var pc pushContent
	if it.OpType != "commit_repo" || json.Unmarshal([]byte(it.Content), &pc) != nil {
		return a
	}
	head := ""
	if pc.HeadCommit != nil {
		head = pc.HeadCommit.Sha1
	}
	if head != "" {
		a.Commits = append(a.Commits, head)
	}
	for _, cm := range pc.Commits {
		if cm.Sha1 != head {
			a.Commits = append(a.Commits, cm.Sha1)
		}
	}
	a.Before, a.After = compareRange(pc.CompareURL)
	return a
}

// compareRange reads before and after out of a compare URL's last segment.
func compareRange(u string) (before, after string) {
	i := strings.LastIndex(u, "/compare/")
	if i < 0 {
		return "", ""
	}
	before, after, ok := strings.Cut(u[i+len("/compare/"):], "...")
	if !ok {
		return "", ""
	}
	return before, after
}
