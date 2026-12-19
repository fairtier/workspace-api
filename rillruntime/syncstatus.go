package rillruntime

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/fairtier/workspace-api/workspace"
)

// SyncStatusClient reads the Rill project's snapshot sidecar's view of its git
// clone: GET /debug/sync-status, behind the sidecar's bearer token
// (snapshot-sidecar's git backend).
type SyncStatusClient struct {
	// HTTPClient overrides the default (tests).
	HTTPClient *http.Client
}

var _ workspace.ProjectSyncStatusReader = (*SyncStatusClient)(nil)

type syncStatus struct {
	State      string `json:"state"`
	Head       string `json:"head"`
	RemoteHead string `json:"remoteHead"`
	LastError  string `json:"lastError"`
}

// SyncStatus asks the sidecar at baseURL.
func (c *SyncStatusClient) SyncStatus(ctx context.Context, baseURL, token string) (workspace.ProjectSyncStatus, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/debug/sync-status", nil)
	if err != nil {
		return workspace.ProjectSyncStatus{}, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	hc := c.HTTPClient
	if hc == nil {
		hc = defaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return workspace.ProjectSyncStatus{}, fmt.Errorf("snapshot sidecar sync-status: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return workspace.ProjectSyncStatus{}, fmt.Errorf("snapshot sidecar sync-status: %s", resp.Status)
	}
	var s syncStatus
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&s); err != nil {
		return workspace.ProjectSyncStatus{}, fmt.Errorf("snapshot sidecar sync-status: decode: %w", err)
	}
	return workspace.ProjectSyncStatus{State: s.State, Head: s.Head, RemoteHead: s.RemoteHead, LastError: s.LastError}, nil
}
