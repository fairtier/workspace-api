package postgres

import (
	"context"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

// CreateNotificationOnce against a real, migrated database (TEST_DATABASE_URL,
// skipped when unset — see testDB): the caller's id is stored, and a second
// insert of it creates nothing and keeps the first row.
func TestCreateNotificationOnce(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM notifications WHERE customer_slug = 'notify-once-test'`); err != nil {
		t.Fatal(err)
	}
	repo := &Repository{DB: db}
	ctx := context.Background()
	const id = "6f1d7c2a-1111-5000-8000-000000000001"

	n := &workspace.Notification{ID: id, CustomerSlug: "notify-once-test", Type: "info", Title: "first", Link: "agents"}
	created, err := repo.CreateNotificationOnce(ctx, n)
	if err != nil || !created || n.CreatedAt.IsZero() {
		t.Fatalf("first: created=%v err=%v at=%v", created, err, n.CreatedAt)
	}
	again := &workspace.Notification{ID: id, CustomerSlug: "notify-once-test", Type: "info", Title: "second"}
	created, err = repo.CreateNotificationOnce(ctx, again)
	if err != nil || created {
		t.Fatalf("second: created=%v err=%v, want not created", created, err)
	}
	list, err := repo.ListNotifications(ctx, "notify-once-test", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].ID != id || list[0].Title != "first" || list[0].Link != "agents" {
		t.Fatalf("stored %+v, want the first notification only", list)
	}
}
