package postgres

import (
	"context"
	"io/fs"
	"strconv"
	"strings"
	"testing"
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
