package main

import (
	"log/slog"
	"net/url"
	"os"

	"github.com/fairtier/workspace-api/rillruntime"
	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

// buildDashboards wires the dashboard status check: after a save to the rill
// repo, ask the workspace's Rill (WORKSPACE_RILL_RUNTIME_URL, in-cluster and
// dial-only — nothing advertises it) whether it loaded the file. Unset, every
// answer is UNAVAILABLE and saves are unaffected. It also hooks the repo
// editor so each rill-repo write records the resources the file defined
// before it.
func buildDashboards(logger *slog.Logger, resolver workspace.Resolver, boxRepo *workspace.BoxRepoService, snapshots workspace.BoxSnapshotCredentialStore) *server.DashboardServer {
	editorURL := os.Getenv("WORKSPACE_RILL_RUNTIME_URL")
	if editorURL != "" {
		if u, err := url.Parse(editorURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			logger.Warn("WORKSPACE_RILL_RUNTIME_URL is not an http(s) URL; dashboard status checks are off", "value", editorURL)
			editorURL = ""
		}
	}
	svc := &workspace.DashboardService{
		Workspaces: resolver,
		Repo:       boxRepo,
		EditorURL:  editorURL,
		NewRuntime: rillruntime.New,
		Snapshots:  snapshots,
		SyncStatus: &rillruntime.SyncStatusClient{},
		Logger:     logger,
	}
	boxRepo.WriteObserver = svc
	return &server.DashboardServer{Service: svc}
}
