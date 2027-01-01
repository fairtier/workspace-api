package server

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	notificationv1 "github.com/fairtier/workspace-api/proto/notification/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// TestPumpNotificationsHeartbeat is the regression guard for the
// StreamNotifications 504: the stream MUST flush a heartbeat frame on connect
// and on a fixed interval while idle, or an idle stream sends no bytes and gets
// cut by Envoy/Cloudflare (surfacing as a 504 + spurious CORS error). It also
// checks that real notifications pass through and are not marked heartbeat.
func TestPumpNotificationsHeartbeat(t *testing.T) {
	ch := make(chan workspace.Notification, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var mu sync.Mutex
	var sent []*notificationv1.Notification
	snapshot := func() []*notificationv1.Notification {
		mu.Lock()
		defer mu.Unlock()
		return append([]*notificationv1.Notification(nil), sent...)
	}

	sendErr := make(chan error, 1)
	go func() {
		sendErr <- pumpNotifications(ctx, ch, 20*time.Millisecond, nil, func(n *notificationv1.Notification) error {
			mu.Lock()
			sent = append(sent, n)
			mu.Unlock()
			return nil
		})
	}()

	// An initial heartbeat must arrive promptly, before any notification.
	waitFor(t, func() bool { return len(snapshot()) >= 1 })
	if !snapshot()[0].Heartbeat {
		t.Fatalf("first frame must be a heartbeat, got %+v", snapshot()[0])
	}

	// At least one more heartbeat must arrive on the interval while idle.
	waitFor(t, func() bool { return len(snapshot()) >= 2 })

	// A real notification passes through, not flagged as a heartbeat.
	ch <- workspace.Notification{ID: "n-1", Type: "info", Title: "hi", CreatedAt: time.Now()}
	waitFor(t, func() bool {
		for _, n := range snapshot() {
			if n.Id == "n-1" {
				return true
			}
		}
		return false
	})
	for _, n := range snapshot() {
		if n.Id == "n-1" && n.Heartbeat {
			t.Fatal("real notification must not be flagged heartbeat")
		}
	}

	// Cancelling the context ends the loop with nil.
	cancel()
	select {
	case err := <-sendErr:
		if err != nil {
			t.Fatalf("pumpNotifications returned %v, want nil on cancel", err)
		}
	case <-time.After(time.Second):
		t.Fatal("pumpNotifications did not return after context cancel")
	}
}

// TestPumpNotificationsSendError propagates a send failure (client gone).
func TestPumpNotificationsSendError(t *testing.T) {
	ch := make(chan workspace.Notification)
	boom := errors.New("client gone")
	err := pumpNotifications(context.Background(), ch, time.Hour, nil, func(*notificationv1.Notification) error {
		return boom // fails on the very first (heartbeat) send
	})
	if !errors.Is(err, boom) {
		t.Fatalf("got %v, want %v", err, boom)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition not met within deadline")
}

// A sign-in is the only caller that may see the administrators'
// notifications: a call made with an access token, the caller's own or the
// workspace's, or through MCP, is not a sign-in.
func TestNotificationCaller(t *testing.T) {
	ctx := core.ContextWithUserID(context.Background(), "user-1")
	if c := notificationCaller(ctx, "user-1"); !c.SignIn || c.ID != "user-1" {
		t.Fatalf("sign-in: %+v", c)
	}
	own := &workspace.AccessToken{ID: "t1", UserSub: "user-1", OwnerKind: workspace.TokenOwnedByPerson}
	if c := notificationCaller(ContextWithAccessToken(ctx, own), "user-1"); c.SignIn {
		t.Fatalf("a person's token: %+v, want no sign-in", c)
	}
	ws := &workspace.AccessToken{ID: "t2", UserSub: "user-1", OwnerKind: workspace.TokenOwnedByWorkspace}
	if c := notificationCaller(ContextWithAccessToken(ctx, ws), ws.Principal()); c.SignIn {
		t.Fatalf("a workspace-owned token: %+v, want no sign-in", c)
	}
	if c := notificationCaller(workspace.ContextWithAgentCall(ctx), "user-1"); c.SignIn {
		t.Fatalf("an MCP call: %+v, want no sign-in", c)
	}
}

// The stream skips a notification the caller no longer sees.
func TestPumpNotificationsSkipsInvisible(t *testing.T) {
	ch := make(chan workspace.Notification, 2)
	ch <- workspace.Notification{ID: "hidden", Audience: workspace.AudienceAdmins}
	ch <- workspace.Notification{ID: "shown"}
	close(ch)
	var ids []string
	visible := func(n *workspace.Notification) bool { return n.Audience != workspace.AudienceAdmins }
	err := pumpNotifications(context.Background(), ch, time.Hour, visible, func(n *notificationv1.Notification) error {
		if !n.Heartbeat {
			ids = append(ids, n.Id)
		}
		return nil
	})
	if err != nil || len(ids) != 1 || ids[0] != "shown" {
		t.Fatalf("sent %v (%v), want only the visible one", ids, err)
	}
}
