package server_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

type fakeReceiver struct {
	err  error
	got  []workspace.GitPushDelivery
	done bool
}

func (f *fakeReceiver) Receive(ctx context.Context, d workspace.GitPushDelivery) error {
	f.got = append(f.got, d)
	// The work outlives the delivery's own request.
	f.done = ctx.Err() == nil
	return f.err
}

func deliver(h http.Handler, event, sig, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/webhooks/gitea/push", strings.NewReader(body))
	if event != "" {
		req.Header.Set("X-Gitea-Event", event)
	}
	if sig != "" {
		req.Header.Set("X-Gitea-Signature", sig)
	}
	req.Header.Set("X-Gitea-Delivery", "d-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// A delivery is handed over whole, and answered by what came of it.
func TestGitPushWebhookHandler(t *testing.T) {
	for name, tc := range map[string]struct {
		event, sig string
		err        error
		want       int
		received   bool
	}{
		"stored":         {event: "push", sig: "ab", want: http.StatusNoContent, received: true},
		"unsigned":       {event: "push", want: http.StatusUnauthorized},
		"not ours":       {event: "push", sig: "ab", err: workspace.ErrGitPushUnauthenticated, want: http.StatusUnauthorized, received: true},
		"not a push":     {event: "push", sig: "ab", err: workspace.ErrGitPushInvalid, want: http.StatusBadRequest, received: true},
		"store down":     {event: "push", sig: "ab", err: errors.New("database"), want: http.StatusInternalServerError, received: true},
		"another event":  {event: "issues", sig: "ab", want: http.StatusNoContent},
		"no event named": {sig: "ab", want: http.StatusNoContent},
	} {
		t.Run(name, func(t *testing.T) {
			f := &fakeReceiver{err: tc.err}
			rec := deliver(server.GitPushWebhookHandler(nil, f), tc.event, tc.sig, `{"ref":"refs/heads/main"}`)
			if rec.Code != tc.want {
				t.Errorf("status = %d, want %d", rec.Code, tc.want)
			}
			if (len(f.got) == 1) != tc.received {
				t.Fatalf("received %d deliveries", len(f.got))
			}
			if tc.received {
				if d := f.got[0]; d.ID != "d-1" || d.Signature != "ab" || string(d.Body) != `{"ref":"refs/heads/main"}` || !f.done {
					t.Errorf("delivery = %+v", d)
				}
			}
		})
	}
	big := strings.Repeat("x", 5<<20)
	if rec := deliver(server.GitPushWebhookHandler(nil, &fakeReceiver{}), "push", "ab", big); rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("a 5 MiB body: status %d", rec.Code)
	}
}
