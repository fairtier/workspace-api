package gitea

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

// Gitea's contents API answers a write with both the new blob and the commit
// that holds it; the dashboard status check is keyed on the pair.
func TestClient_PutContentsCommit_ReportsCommit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"content":{"sha":"blob1"},"commit":{"sha":"commit1"}}`))
	}))
	defer srv.Close()

	res, err := testClient(srv).PutContentsCommit(context.Background(), "rill", "metrics/m.yaml", "x", "", "msg", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.SHA != "blob1" || res.CommitSHA != "commit1" {
		t.Fatalf("got %+v, want blob1/commit1", res)
	}
}
