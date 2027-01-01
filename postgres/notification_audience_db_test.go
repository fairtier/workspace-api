package postgres

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// notificationAudienceMigration adds notifications.audience.
const notificationAudienceMigration = 37

// slugResolver resolves every caller to one workspace.
type slugResolver struct {
	workspace.Resolver
	slug string
}

func (r slugResolver) GetWorkspaceByUser(context.Context, core.UserID) (*workspace.Workspace, error) {
	return &workspace.Workspace{Slug: r.slug}, nil
}

// The audience filter against a real, migrated database, through the
// service as the API runs it: an administrator signed in sees, counts and
// marks the administrators' notifications; a member, the administrator's own
// token and a workspace-owned token see only the members' ones, cannot mark
// an administrators' one read by its id, and their mark-all leaves it unread.
func TestNotificationAudience_RoleFiltering(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	ctx := context.Background()
	slug := fmt.Sprintf("audience-%d", time.Now().UnixNano())
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM notifications WHERE customer_slug LIKE $1`, slug+"%") })

	repo := &Repository{DB: db}
	svc := &workspace.NotificationService{
		Workspaces:    slugResolver{slug: slug},
		Notifications: repo,
		Members: &workspace.StaticMemberDirectory{Members: []workspace.Member{
			{Subject: "admin", Admin: true},
			{Subject: "member"},
		}},
	}
	if err := svc.Notify(ctx, workspace.Notification{CustomerSlug: slug, Title: "everyone"}); err != nil {
		t.Fatal(err)
	}
	reminderID := "6f1d7c2a-3333-5000-8000-000000000003"
	if raised, err := svc.NotifyOnce(ctx, workspace.Notification{
		ID: reminderID, CustomerSlug: slug, Title: "admins", Audience: workspace.AudienceAdmins,
	}); err != nil || !raised {
		t.Fatalf("NotifyOnce: raised=%v err=%v", raised, err)
	}
	// Another workspace's administrators' notification is never listed.
	if err := svc.Notify(ctx, workspace.Notification{CustomerSlug: slug + "-other", Title: "other", Audience: workspace.AudienceAdmins}); err != nil {
		t.Fatal(err)
	}

	admin := workspace.NotificationCaller{ID: "admin", SignIn: true}
	member := workspace.NotificationCaller{ID: "member", SignIn: true}
	adminsToken := workspace.NotificationCaller{ID: "admin"}
	wsToken := workspace.NotificationCaller{ID: core.TokenPrincipal("tok"), SignIn: true}

	list := func(c workspace.NotificationCaller) []string {
		t.Helper()
		ns, err := svc.List(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, n := range ns {
			out = append(out, n.Title+"/"+string(n.Audience))
		}
		return out
	}
	unread := func(c workspace.NotificationCaller) int {
		t.Helper()
		n, err := svc.UnreadCount(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}

	if got := list(admin); len(got) != 2 || got[0] != "admins/admins" || got[1] != "everyone/members" {
		t.Fatalf("administrator sees %v", got)
	}
	for name, c := range map[string]workspace.NotificationCaller{"member": member, "admin's token": adminsToken, "workspace token": wsToken} {
		if got := list(c); len(got) != 1 || got[0] != "everyone/members" {
			t.Errorf("%s sees %v, want the members' notification only", name, got)
		}
		if n := unread(c); n != 1 {
			t.Errorf("%s counts %d unread, want 1", name, n)
		}
	}
	if n := unread(admin); n != 2 {
		t.Fatalf("administrator counts %d unread, want 2", n)
	}

	if err := svc.MarkRead(ctx, member, reminderID); !errors.Is(err, workspace.ErrNotificationNotFound) {
		t.Fatalf("a member marks the administrators' one: %v, want ErrNotificationNotFound", err)
	}
	if err := svc.MarkAllRead(ctx, adminsToken); err != nil {
		t.Fatal(err)
	}
	if n := unread(admin); n != 1 {
		t.Fatalf("after the token's mark-all the administrator counts %d unread, want 1 (theirs)", n)
	}
	if err := svc.MarkRead(ctx, admin, reminderID); err != nil {
		t.Fatalf("the administrator marks it: %v", err)
	}
	if n := unread(admin); n != 0 {
		t.Fatalf("after the administrator's mark, %d unread, want 0", n)
	}

	// The column refuses an audience it does not know.
	if err := repo.CreateNotification(ctx, &workspace.Notification{CustomerSlug: slug, Title: "x", Audience: "everyone"}); err == nil {
		t.Fatal("an unknown audience was stored")
	}
}

// Rolling back 000037 deletes the administrators' notifications, which an
// older release would show to every member, keeps the rest, and drops the
// column; going up again gives what is left the members' audience.
func TestNotificationAudienceMigrationDown(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	ctx := context.Background()
	slug := fmt.Sprintf("audience-down-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM notifications WHERE customer_slug = $1`, slug)
		if err := Migrate(db); err != nil {
			t.Errorf("migrate back up: %v", err)
		}
	})
	repo := &Repository{DB: db}
	for _, n := range []workspace.Notification{
		{CustomerSlug: slug, Title: "everyone"},
		{CustomerSlug: slug, Title: "admins", Audience: workspace.AudienceAdmins},
	} {
		if err := repo.CreateNotification(ctx, &n); err != nil {
			t.Fatal(err)
		}
	}

	migrateTo(t, db, notificationAudienceMigration-1)
	var titles []string
	rows, err := db.QueryContext(ctx, `SELECT title FROM notifications WHERE customer_slug = $1`, slug)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		titles = append(titles, s)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if len(titles) != 1 || titles[0] != "everyone" {
		t.Fatalf("after down: %v, want the members' notification only", titles)
	}
	var hasColumn bool
	if err := db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'notifications' AND column_name = 'audience')`).Scan(&hasColumn); err != nil || hasColumn {
		t.Fatalf("audience column after down: %v, %v", hasColumn, err)
	}
	// The older release's insert, without the column.
	if _, err := db.ExecContext(ctx, `INSERT INTO notifications (customer_slug, type, title) VALUES ($1, 'info', 'older')`, slug); err != nil {
		t.Fatal(err)
	}

	if err := Migrate(db); err != nil {
		t.Fatalf("up again: %v", err)
	}
	ns, err := repo.ListNotifications(ctx, slug, []workspace.NotificationAudience{workspace.AudienceMembers}, 10)
	if err != nil || len(ns) != 2 {
		t.Fatalf("after up again: %v (%v), want both rows as the members'", ns, err)
	}
}
