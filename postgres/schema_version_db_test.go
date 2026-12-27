package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// After Migrate, the database reports the newest migration this binary
// embeds: the number the health check hands to whoever compares schemas.
func TestSchemaVersion_IsTheNewestMigration(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	got, err := SchemaVersion(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	if want := newestMigration(t); got != want {
		t.Errorf("SchemaVersion() = %d, want %d", got, want)
	}
}

func newestMigration(t *testing.T) int64 {
	t.Helper()
	files, err := fs.Glob(migrations, "migrations/*.up.sql")
	if err != nil || len(files) == 0 {
		t.Fatalf("no embedded migrations (%v)", err)
	}
	var newest int64
	for _, f := range files {
		n, err := strconv.ParseInt(strings.SplitN(strings.TrimPrefix(f, "migrations/"), "_", 2)[0], 10, 64)
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		newest = max(newest, n)
	}
	return newest
}

// No row is schema 0, and a dirty row is an error: its version is neither the
// schema before the failed migration nor the one after it, so it must never be
// reported as if it were either. Run in a schema of its own, because the test
// database is shared.
func TestSchemaVersion_NoRowAndDirty(t *testing.T) {
	admin := testDB(t)
	schema := fmt.Sprintf("schema_version_test_%d", time.Now().UnixNano())
	if _, err := admin.Exec(`CREATE SCHEMA ` + schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = admin.Exec(`DROP SCHEMA ` + schema + ` CASCADE`) })
	u, err := url.Parse(os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	db, err := sql.Open("pgx", u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := context.Background()
	if _, err := db.Exec(`CREATE TABLE schema_migrations (version bigint NOT NULL PRIMARY KEY, dirty boolean NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if got, err := SchemaVersion(ctx, db); err != nil || got != 0 {
		t.Errorf("no row: SchemaVersion() = %d, %v; want 0, nil", got, err)
	}
	if _, err := db.Exec(`INSERT INTO schema_migrations VALUES (31, true)`); err != nil {
		t.Fatal(err)
	}
	if got, err := SchemaVersion(ctx, db); err == nil || !strings.Contains(err.Error(), "dirty") {
		t.Errorf("dirty: SchemaVersion() = %d, %v; want a dirty error", got, err)
	}
}
