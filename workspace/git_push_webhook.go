package workspace

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"strings"
	"time"
)

// The push webhooks (git_push.go): the workspace ensures one on each of its
// repositories, as an admin collaborator (the rights its Gitea user already
// has for the push mirrors), never as a site admin. Gitea shows a hook's
// secret to nobody and an edit cannot change it, so the workspace keeps the
// hook's id beside the secret it made it with: a hook at the address that
// the record does not name (made by hand, or left from a lost record) is
// deleted and a new one made. A customer who deletes the hook gets it back
// on the next pass; one who disables it gets it enabled again. One who
// changes its secret (which the workspace cannot see) gets deliveries
// refused: after a few in a row the hook is replaced (git_push_watch.go).
//
// Each repository's hook delivers to its own address, the route's base
// (WORKSPACE_GITEA_WEBHOOK_URL) and the repository's name, so the receiver
// knows which secret to check before it reads any of the body. A hook at the
// base itself is 0.101's, one address for every repository: it is replaced.

// RepoHook is one webhook of a repository, as Gitea lists it.
type RepoHook struct {
	ID     int64
	URL    string
	Active bool
	Events []string
	// ContentType is "json" or "form".
	ContentType string
	// BranchFilter is the glob of branches it delivers for ("" or "*":
	// every one).
	BranchFilter string
}

// RepoHookClient manages a repository's webhooks in the box's Gitea.
type RepoHookClient interface {
	// ListHooks lists repo's webhooks; ErrGitRepoNotFound when the
	// repository does not exist.
	ListHooks(ctx context.Context, repo string) ([]RepoHook, error)
	// CreatePushHook makes an active JSON push webhook for every branch,
	// signed with secret, and returns its id.
	CreatePushHook(ctx context.Context, repo, url, secret string) (int64, error)
	// ActivatePushHook sets an existing hook back to an active JSON push
	// webhook for every branch at url, its secret untouched.
	ActivatePushHook(ctx context.Context, repo string, id int64, url string) error
	DeleteHook(ctx context.Context, repo string, id int64) error
}

// ErrGitRepoNotFound means the repository is not in the box's Gitea.
var ErrGitRepoNotFound = errors.New("the repository does not exist")

// GitPushWebhooks keeps the push webhooks in place.
type GitPushWebhooks struct {
	Workspaces  Resolver
	Credentials BoxGitCredentialStore
	NewClient   func(baseURL, username, token string) RepoHookClient
	Store       GitPushStore
	// URL is where the box's Gitea delivers (WORKSPACE_GITEA_WEBHOOK_URL):
	// this process's push route, by an address Gitea's ALLOWED_HOST_LIST
	// admits; each repository's hook delivers to URL/<repo> (HookURL).
	// Empty: no webhook is made, and none is touched.
	URL     string
	Slug    string
	Auditor *Auditor
	Logger  *slog.Logger
	// Watch, optional, is the receiver's count of refused deliveries: a
	// repository it names as due has its hook replaced, and it wakes Run.
	Watch *GitPushSignatureWatch
	// Random is a seam for tests; nil uses crypto/rand.
	Random func() string
}

// Run ensures the webhooks now and then every interval; a pass that fails
// (Gitea not up yet) is tried again within a minute.
func (w *GitPushWebhooks) Run(ctx context.Context, interval time.Duration) {
	if w.URL == "" {
		if w.Logger != nil {
			w.Logger.Warn("push webhooks off: WORKSPACE_GITEA_WEBHOOK_URL is not set, so git edits are recorded without who pushed them")
		}
		return
	}
	for {
		wait := interval
		if err := w.EnsureOnce(ctx); err != nil {
			if w.Logger != nil {
				w.Logger.WarnContext(ctx, "push webhooks: ensure", "err", err)
			}
			wait = min(interval, time.Minute)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		case <-w.Watch.Wake():
		}
	}
}

// EnsureOnce makes sure each repository has its push webhook.
func (w *GitPushWebhooks) EnsureOnce(ctx context.Context) error {
	if w.URL == "" {
		return nil
	}
	ws, err := w.Workspaces.GetWorkspace(ctx, w.Slug)
	if err != nil {
		return fmt.Errorf("get workspace: %w", err)
	}
	if !ws.OnVM {
		return nil
	}
	cred, err := w.Credentials.GetBoxGitCredential(ctx, w.Slug)
	if err != nil {
		return fmt.Errorf("box git credential: %w", err)
	}
	client := w.NewClient(ws.BoxGiteaURL(), cred.Username, cred.Token)
	var errs []error
	for _, repo := range gitPushRepos {
		if repo == rillRepo && !ws.RillEnabled {
			continue
		}
		if err := w.ensure(ctx, client, repo); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", repo, err))
		}
	}
	return errors.Join(errs...)
}

func (w *GitPushWebhooks) ensure(ctx context.Context, client RepoHookClient, repo string) error {
	hooks, err := client.ListHooks(ctx, repo)
	if errors.Is(err, ErrGitRepoNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	rec, err := w.Store.GetGitPushWebhook(ctx, w.Slug, repo)
	if err != nil {
		return err
	}
	ours, strays := w.sortHooks(repo, hooks, rec)
	// Its deliveries keep failing the signature: its secret was changed.
	refused := ours != nil && w.Watch.due(repo)
	if refused {
		strays, ours = append(strays, *ours), nil
	}
	if err := deleteHooks(ctx, client, repo, strays); err != nil {
		return err
	}
	switch {
	case ours == nil:
		return w.create(ctx, client, repo, rec != nil || len(strays) > 0, refused)
	case !ours.delivering():
		return client.ActivatePushHook(ctx, repo, ours.ID, w.HookURL(repo))
	}
	return nil
}

func deleteHooks(ctx context.Context, client RepoHookClient, repo string, hooks []RepoHook) error {
	for _, h := range hooks {
		if err := client.DeleteHook(ctx, repo, h.ID); err != nil {
			return fmt.Errorf("delete webhook %d: %w", h.ID, err)
		}
	}
	return nil
}

// HookURL is the address repo's hook delivers to: the route's base and the
// repository's name.
func (w *GitPushWebhooks) HookURL(repo string) string {
	return GitPushHookURL(w.URL, repo)
}

// GitPushHookURL is the address repo's hook delivers to under base
// (WORKSPACE_GITEA_WEBHOOK_URL).
func GitPushHookURL(base, repo string) string {
	return strings.TrimRight(base, "/") + "/" + url.PathEscape(repo)
}

// delivering: active, JSON, for pushes alone, to every branch.
func (h *RepoHook) delivering() bool {
	return h.Active && slices.Equal(h.Events, []string{"push"}) && h.ContentType == "json" &&
		(h.BranchFilter == "" || h.BranchFilter == "*")
}

// sortHooks finds the hook the record names at repo's address, and the
// strays: hooks at the address the record does not name (their secret is
// unknown), hooks at the route's base (0.101's one address for every
// repository) and the record's hook at an old address. Every other hook is
// not ours.
func (w *GitPushWebhooks) sortHooks(repo string, hooks []RepoHook, rec *GitPushWebhook) (ours *RepoHook, strays []RepoHook) {
	addr := w.HookURL(repo)
	for i, h := range hooks {
		recorded := rec != nil && h.ID == rec.HookID
		switch {
		case recorded && rec.URL == addr && h.URL == addr:
			ours = &hooks[i]
		case recorded, h.URL == addr, h.URL == w.URL:
			strays = append(strays, h)
		}
	}
	return ours, strays
}

// create makes the hook with a new secret and records both; refused: it
// replaces one whose deliveries kept failing the signature.
func (w *GitPushWebhooks) create(ctx context.Context, client RepoHookClient, repo string, replaced, refused bool) error {
	secret := w.newSecret()
	addr := w.HookURL(repo)
	id, err := client.CreatePushHook(ctx, repo, addr, secret)
	if err != nil {
		return fmt.Errorf("create webhook: %w", err)
	}
	if err := w.Store.SetGitPushWebhook(ctx, w.Slug, GitPushWebhook{Repo: repo, HookID: id, URL: addr, Secret: secret}); err != nil {
		// A hook whose secret nobody keeps would only be refused.
		_ = client.DeleteHook(context.WithoutCancel(ctx), repo, id)
		return fmt.Errorf("record webhook: %w", err)
	}
	action := "push_webhook.create"
	if replaced {
		action = "push_webhook.replace"
	}
	w.Auditor.Record(ctx, &AuditEvent{
		CustomerSlug: w.Slug, Category: AuditSystem, Action: action, Procedure: "system",
		Actor:        AuditActor{Kind: AuditActorSystem, ID: "workspace", CredentialKind: AuditCredNone, Client: AuditClientSystem},
		ResourceKind: "push_webhook", ResourceName: repo,
	})
	if refused {
		w.Watch.replaced(ctx, repo)
	}
	if w.Logger != nil {
		w.Logger.InfoContext(ctx, "push webhook made", "repo", repo, "replaced", replaced, "signature_refused", refused)
	}
	return nil
}

// newSecret is 256 random bits, as text.
func (w *GitPushWebhooks) newSecret() string {
	if w.Random != nil {
		return w.Random()
	}
	return rand.Text() + rand.Text()
}
