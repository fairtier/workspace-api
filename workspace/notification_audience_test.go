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

// The live push carries an administrators' notification to an
// administrator's stream only, and Visible stops it once they are demoted.
func TestNotificationAudience_LivePush(t *testing.T) {
	ctx := context.Background()
	admin := workspace.NotificationCaller{ID: bellAdmin, SignIn: true}
	member := workspace.NotificationCaller{ID: bellMember, SignIn: true}
	svc, dir := newAudienceService(t)

	adminCh, cancelA, err := svc.Subscribe(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	defer cancelA()
	memberCh, cancelM, err := svc.Subscribe(ctx, member)
	if err != nil {
		t.Fatal(err)
	}
	defer cancelM()

	if err := svc.Notify(ctx, workspace.Notification{CustomerSlug: "acme", Title: "secret", Audience: workspace.AudienceAdmins}); err != nil {
		t.Fatal(err)
	}
	if err := svc.Notify(ctx, workspace.Notification{CustomerSlug: "acme", Title: "public"}); err != nil {
		t.Fatal(err)
	}
	next := func(ch <-chan workspace.Notification) string {
		select {
		case n := <-ch:
			return n.Title
		case <-time.After(time.Second):
			return "(nothing)"
		}
	}
	if got := next(memberCh); got != "public" {
		t.Fatalf("member's stream got %q first, want the public one only", got)
	}
	secret := workspace.Notification{Title: "secret", Audience: workspace.AudienceAdmins}
	if got := next(adminCh); got != "secret" {
		t.Fatalf("admin's stream got %q, want the administrators' one", got)
	}
	if !svc.Visible(ctx, admin, &secret) {
		t.Fatal("Visible: an administrator no longer sees an administrators' notification")
	}
	dir.Remove(bellAdmin)
	dir.Add(workspace.Member{Subject: bellAdmin})
	if svc.Visible(ctx, admin, &secret) {
		t.Fatal("Visible: a demoted administrator still sees an administrators' notification")
	}
	if !svc.Visible(ctx, member, &workspace.Notification{Title: "public"}) {
		t.Fatal("Visible: a member does not see a members' notification")
	}
}
