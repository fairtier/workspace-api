package postgres

import (
	"context"
	"sync"
	"sync/atomic"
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
	list, err := repo.ListNotifications(ctx, "notify-once-test", []workspace.NotificationAudience{workspace.AudienceMembers}, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].ID != id || list[0].Title != "first" || list[0].Link != "agents" {
		t.Fatalf("stored %+v, want the first notification only", list)
	}
}

// Two writers racing on one id (two replicas, or a pass overlapping a
// restart) create it exactly once.
func TestCreateNotificationOnce_Concurrent(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM notifications WHERE customer_slug = 'notify-once-race'`); err != nil {
		t.Fatal(err)
	}
	repo := &Repository{DB: db}
	const id = "6f1d7c2a-2222-5000-8000-000000000002"
	const writers = 8
	var wg sync.WaitGroup
	var created atomic.Int32
	errs := make(chan error, writers)
	for range writers {
		wg.Go(func() {
			n := &workspace.Notification{ID: id, CustomerSlug: "notify-once-race", Type: "info", Title: "race"}
			ok, err := repo.CreateNotificationOnce(context.Background(), n)
			if err != nil {
				errs <- err
				return
			}
			if ok {
				created.Add(1)
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if got := created.Load(); got != 1 {
		t.Fatalf("created %d times, want 1", got)
	}
}
