package postgres

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"

	"github.com/golang-migrate/migrate/v4"
	pgxv5 "github.com/golang-migrate/migrate/v4/database/pgx/v5"
	"github.com/golang-migrate/migrate/v4/source/iofs"

	"github.com/fairtier/workspace-api/crypto"
)

// The migration set covers only the workspace plane's own tables, and expects
// a database dedicated to it. Migrate writes golang-migrate's schema_migrations
// bookkeeping table, so pointing it at a database that carries an unrelated
// migration history will not work.
//
//go:embed migrations/*.sql
var migrations embed.FS

func Migrate(db *sql.DB) error {
	source, err := iofs.New(migrations, "migrations")
	if err != nil {
		return fmt.Errorf("postgres: open migration source: %w", err)
	}

	driver, err := pgxv5.WithInstance(db, &pgxv5.Config{})
	if err != nil {
		return fmt.Errorf("postgres: open migration driver: %w", err)
	}

	m, err := migrate.NewWithInstance("iofs", source, "pgx5", driver)
	if err != nil {
		return fmt.Errorf("postgres: create migrator: %w", err)
	}

	if err := m.Up(); err != nil && err != migrate.ErrNoChange {
		return fmt.Errorf("postgres: run migrations: %w", err)
	}

	return nil
}

// SchemaVersion reads the version Migrate recorded: the number of the newest
// migration applied to db (golang-migrate's schema_migrations row). It reports
// what the database holds, not what this binary embeds; the two differ only
// while someone migrates the database by hand, which is exactly when a caller
// comparing schemas needs the database's answer. 0 means no migration has run.
//
// A dirty row (a migration that failed part-way) is an error: its version is
// neither the old schema nor the new one, and Migrate refuses to start on it.
func SchemaVersion(ctx context.Context, db *sql.DB) (int64, error) {
	var (
		version int64
		dirty   bool
	)
	err := db.QueryRowContext(ctx, `SELECT version, dirty FROM schema_migrations LIMIT 1`).Scan(&version, &dirty)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return 0, nil
	case err != nil:
		return 0, fmt.Errorf("postgres: read schema version: %w", err)
	case dirty:
		return 0, fmt.Errorf("postgres: schema version %d is dirty: a migration failed part-way", version)
	}
	return version, nil
}

// MigrateEncryptCredentials encrypts any plaintext source_credentials rows.
// Idempotent: only processes rows without the "enc:" prefix.
func MigrateEncryptCredentials(db *sql.DB, enc crypto.Encryptor) error {
	if enc == nil {
		return nil
	}

	rows, err := db.Query(`SELECT id, source_credentials FROM pipelines WHERE source_credentials NOT LIKE 'enc:%'`)
	if err != nil {
		return fmt.Errorf("postgres: query plaintext credentials: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var id string
		var creds string
		if err := rows.Scan(&id, &creds); err != nil {
			return fmt.Errorf("postgres: scan credential row: %w", err)
		}

		encrypted, err := enc.Encrypt([]byte(creds))
		if err != nil {
			return fmt.Errorf("postgres: encrypt credentials for pipeline %s: %w", id, err)
		}

		if _, err := db.Exec(`UPDATE pipelines SET source_credentials = $1 WHERE id = $2`, encrypted, id); err != nil {
			return fmt.Errorf("postgres: update encrypted credentials for pipeline %s: %w", id, err)
		}
	}

	return rows.Err()
}
