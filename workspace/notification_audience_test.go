package workspace_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

const (
	bellAdmin  core.UserID = "user-admin"
	bellMember core.UserID = "user-member"
)

// newAudienceService is a notification service for "acme" with one
// administrator and one member, holding one notification for each audience.
func newAudienceService(t *testing.T) (*workspace.NotificationService, *workspace.StaticMemberDirectory) {
	t.Helper()
	dir := &workspace.StaticMemberDirectory{Members: []workspace.Member{
		{Subject: bellAdmin, Admin: true},
		{Subject: bellMember},
	}}
	svc := &workspace.NotificationService{
		Workspaces:    acmeReader(),
		Notifications: &mockNotificationRepo{},
		Broker:        workspace.NewNotificationBroker(),
		Members:       dir,
	}
	ctx := context.Background()
	if err := svc.Notify(ctx, workspace.Notification{CustomerSlug: "acme", Title: "for everyone"}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Notify(ctx, workspace.Notification{CustomerSlug: "acme", Title: "for admins", Audience: workspace.AudienceAdmins}); err != nil {
		t.Fatal(err)
	}
	return svc, dir
}

func bellTitles(list []workspace.Notification) string {
	var out []string
	for _, n := range list {
		out = append(out, n.Title)
	}
	return strings.Join(out, ",")
}

// Who sees the administrators' notification: an administrator signed in as
// themselves, and nobody else — not a member, not the administrator's own
// access token or agent, not a workspace-owned token, not while the
// directory cannot be asked.
func TestNotificationAudience_WhoSeesWhat(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name   string
		caller workspace.NotificationCaller
		outage bool
		want   string
		unread int
	}{
		{"administrator signed in", workspace.NotificationCaller{ID: bellAdmin, SignIn: true}, false, "for admins,for everyone", 2},
		{"member signed in", workspace.NotificationCaller{ID: bellMember, SignIn: true}, false, "for everyone", 1},
		{"administrator's token or agent", workspace.NotificationCaller{ID: bellAdmin}, false, "for everyone", 1},
		{"workspace-owned token", workspace.NotificationCaller{ID: core.TokenPrincipal("tok-1"), SignIn: true}, false, "for everyone", 1},
		{"not a member", workspace.NotificationCaller{ID: "user-gone", SignIn: true}, false, "for everyone", 1},
		{"directory outage", workspace.NotificationCaller{ID: bellAdmin, SignIn: true}, true, "for everyone", 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, dir := newAudienceService(t)
			if tc.outage {
				dir.Fail(errors.New("casdoor down"))
			}
			list, err := svc.List(ctx, tc.caller)
			if err != nil {
				t.Fatal(err)
			}
			if got := bellTitles(list); got != tc.want {
				t.Errorf("list = %q, want %q", got, tc.want)
			}
			if n, err := svc.UnreadCount(ctx, tc.caller); err != nil || n != tc.unread {
				t.Errorf("unread = %d (%v), want %d", n, err, tc.unread)
			}
		})
	}

	t.Run("no directory configured", func(t *testing.T) {
		svc, _ := newAudienceService(t)
		svc.Members = nil
		list, err := svc.List(ctx, workspace.NotificationCaller{ID: bellAdmin, SignIn: true})
		if err != nil || bellTitles(list) != "for everyone" {
			t.Fatalf("list = %q (%v), want the members' only", bellTitles(list), err)
		}
	})
}

// A member can neither mark an administrators' notification read by its id
// nor with mark-all; an administrator can.
func TestNotificationAudience_MarkRead(t *testing.T) {
	ctx := context.Background()
	admin := workspace.NotificationCaller{ID: bellAdmin, SignIn: true}
	member := workspace.NotificationCaller{ID: bellMember, SignIn: true}

	svc, _ := newAudienceService(t)
	all, err := svc.List(ctx, admin)
	if err != nil || len(all) != 2 {
		t.Fatalf("admin list: %v (%v)", all, err)
	}
	adminsID := all[0].ID // newest first: "for admins"
	if err := svc.MarkRead(ctx, member, adminsID); !errors.Is(err, workspace.ErrNotificationNotFound) {
		t.Fatalf("member marks the administrators' one: err = %v, want ErrNotificationNotFound", err)
	}
	if err := svc.MarkAllRead(ctx, member); err != nil {
		t.Fatal(err)
	}
	if n, _ := svc.UnreadCount(ctx, admin); n != 1 {
		t.Fatalf("after a member's mark-all, the administrators have %d unread, want 1", n)
	}
	if err := svc.MarkRead(ctx, admin, adminsID); err != nil {
		t.Fatalf("admin marks it: %v", err)
	}
	if n, _ := svc.UnreadCount(ctx, admin); n != 0 {
		t.Fatalf("after the administrator's mark, %d unread, want 0", n)
	}
}

// The live push, as the stream delivers it (Subscribe, then Visible for
// each): an administrators' notification reaches an administrator only; a
// token's stream is never subscribed to one; and the role is asked per
// notification, so a stream opened during an outage, or before a demotion,
// follows the directory's current answer.
func TestNotificationAudience_LivePush(t *testing.T) {
	ctx := context.Background()
	admin := workspace.NotificationCaller{ID: bellAdmin, SignIn: true}
	member := workspace.NotificationCaller{ID: bellMember, SignIn: true}
	token := workspace.NotificationCaller{ID: bellAdmin}
	svc, dir := newAudienceService(t)

	dir.Fail(errors.New("casdoor down")) // the administrator's stream opens during an outage
	subscribe := func(c workspace.NotificationCaller) (<-chan workspace.Notification, func()) {
		t.Helper()
		ch, cancel, err := svc.Subscribe(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		return ch, cancel
	}
	adminCh, cancelA := subscribe(admin)
	defer cancelA()
	memberCh, cancelM := subscribe(member)
	defer cancelM()
	tokenCh, cancelT := subscribe(token)
	defer cancelT()

	// delivered is what a stream sends of one notification raised now.
	delivered := func(n workspace.Notification, c workspace.NotificationCaller, ch <-chan workspace.Notification) bool {
		t.Helper()
		select {
		case got := <-ch:
			if got.Title != n.Title {
				t.Fatalf("stream got %q, want %q", got.Title, n.Title)
			}
			return svc.Visible(ctx, c, &got)
		case <-time.After(100 * time.Millisecond):
			return false
		}
	}
	raise := func(n workspace.Notification) {
		t.Helper()
		if err := svc.Notify(ctx, n); err != nil {
			t.Fatal(err)
		}
	}
	secret := workspace.Notification{CustomerSlug: "acme", Title: "secret", Audience: workspace.AudienceAdmins}

	raise(secret)
	if delivered(secret, admin, adminCh) {
		t.Fatal("during the outage the administrator's stream delivered an administrators' notification")
	}
	if delivered(secret, member, memberCh) || delivered(secret, token, tokenCh) {
		t.Fatal("a member's or a token's stream delivered an administrators' notification")
	}

	dir.Fail(nil) // the directory answers again: the same stream delivers it
	raise(secret)
	if !delivered(secret, admin, adminCh) {
		t.Fatal("after the outage the administrator's stream did not deliver an administrators' notification")
	}
	if delivered(secret, member, memberCh) || delivered(secret, token, tokenCh) {
		t.Fatal("a member's or a token's stream delivered an administrators' notification")
	}

	public := workspace.Notification{CustomerSlug: "acme", Title: "public"}
	raise(public)
	for name, c := range map[string]workspace.NotificationCaller{"admin": admin, "member": member, "token": token} {
		ch := map[string]<-chan workspace.Notification{"admin": adminCh, "member": memberCh, "token": tokenCh}[name]
		if !delivered(public, c, ch) {
			t.Fatalf("%s's stream did not deliver a members' notification", name)
		}
	}

	dir.Remove(bellAdmin) // demoted while the stream is open
	dir.Add(workspace.Member{Subject: bellAdmin})
	raise(secret)
	if delivered(secret, admin, adminCh) {
		t.Fatal("a demoted administrator's stream still delivered an administrators' notification")
	}
}
