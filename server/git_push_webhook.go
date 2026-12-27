package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// gitPushWebhookRoute is where the box's Gitea delivers its push events
// (workspace/git_push.go). Authenticated by the hook's signature alone,
// which is checked before anything else is done.
const gitPushWebhookRoute = "POST /webhooks/gitea/push"

// gitPushBodyMax caps a delivery. Gitea's push payload lists at most
// FEED_MAX_COMMIT_NUM commits with their changed file names; anything far
// larger is not a delivery of ours.
const gitPushBodyMax = 4 << 20

// gitPushWorkTimeout bounds the work after a signed delivery is read:
// listing its range, and a gap's, through the Gitea API. It outlives the
// request (Gitea gives up after its DELIVER_TIMEOUT, 5s by default), so a
// slow listing is still stored.
const gitPushWorkTimeout = 2 * time.Minute

// GitPushReceiver stores a signed push delivery (workspace.GitPushReceiver).
type GitPushReceiver interface {
	Receive(ctx context.Context, d workspace.GitPushDelivery) error
}

// RegisterGitPushWebhook mounts the push webhook's route. Only a deployment
// that serves one workspace and ensures its webhooks mounts it.
func RegisterGitPushWebhook(mux Router, logger *slog.Logger, receiver GitPushReceiver) {
	if receiver == nil {
		return
	}
	mux.HandleFunc(gitPushWebhookRoute, GitPushWebhookHandler(logger, receiver))
}

// GitPushWebhookHandler answers a delivery: 204 once it is stored (or is
// not a push, which the hook does not send), 401 when no webhook of the
// workspace signed it, 400 when it is not a push to a workspace repository,
// 500 when the workspace could not store it.
func GitPushWebhookHandler(logger *slog.Logger, receiver GitPushReceiver) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, gitPushBodyMax))
		if err != nil {
			http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
			return
		}
		sig := r.Header.Get("X-Gitea-Signature")
		if sig == "" {
			http.Error(w, workspace.ErrGitPushUnauthenticated.Error(), http.StatusUnauthorized)
			return
		}
		if ev := r.Header.Get("X-Gitea-Event"); ev != "push" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), gitPushWorkTimeout)
		defer cancel()
		err = receiver.Receive(ctx, workspace.GitPushDelivery{ID: r.Header.Get("X-Gitea-Delivery"), Signature: sig, Body: body})
		switch {
		case err == nil:
			w.WriteHeader(http.StatusNoContent)
		case errors.Is(err, workspace.ErrGitPushUnauthenticated):
			http.Error(w, err.Error(), http.StatusUnauthorized)
		case errors.Is(err, workspace.ErrGitPushInvalid):
			http.Error(w, err.Error(), http.StatusBadRequest)
		default:
			if logger != nil {
				logger.WarnContext(ctx, "push webhook: delivery not stored; the next one to its branch fills it in", "err", err)
			}
			http.Error(w, "the push could not be stored", http.StatusInternalServerError)
		}
	}
}
