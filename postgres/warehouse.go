package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

var _ workspace.WarehouseLabelStore = (*Repository)(nil)

// ListWarehouseLabels returns the workspace's warehouse display names and
// versions by Lakekeeper warehouse id (migrations 000022, 000024).
func (r *Repository) ListWarehouseLabels(ctx context.Context, customerSlug string) (map[string]workspace.WarehouseLabel, error) {
	rows, err := r.DB.QueryContext(ctx,
		`SELECT id, display_name, storage_credential_fingerprint, version FROM warehouses WHERE customer_slug = $1`, customerSlug)
	if err != nil {
		return nil, fmt.Errorf("postgres: list warehouse labels: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]workspace.WarehouseLabel{}
	for rows.Next() {
		var id string
		var l workspace.WarehouseLabel
		if err := rows.Scan(&id, &l.DisplayName, &l.CredentialFingerprint, &l.Version); err != nil {
			return nil, fmt.Errorf("postgres: scan warehouse label: %w", err)
		}
		out[id] = l
	}
	return out, rows.Err()
}

// SetWarehouseLabel stores a warehouse's display name and storage credential
// fingerprint and returns the
// version it left the warehouse at. A label under the same name with another
// id belongs to a warehouse that is gone from the catalog (deleted and made
// again outside this service), and is dropped. With pre set, the label must
// be at that version, 0 meaning there is none yet; otherwise nothing is
// written and *workspace.ErrVersionConflict is returned.
func (r *Repository) SetWarehouseLabel(ctx context.Context, customerSlug string, w core.Warehouse, pre workspace.Precondition) (int64, error) {
	var version int64
	err := r.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM warehouses WHERE customer_slug = $1 AND name = $2 AND id <> $3`,
			customerSlug, w.Name, w.ID); err != nil {
			return fmt.Errorf("postgres: drop stale warehouse label: %w", err)
		}
		query, args := warehouseLabelWrite(customerSlug, w, pre)
		err := tx.QueryRowContext(ctx, query, args...).Scan(&version)
		if errors.Is(err, sql.ErrNoRows) && pre.Set() {
			return warehouseLabelRefused(ctx, tx, customerSlug, w.ID, pre)
		}
		if err != nil {
			return fmt.Errorf("postgres: set warehouse label: %w", err)
		}
		return nil
	})
	return version, err
}

// warehouseLabelWrite is the statement SetWarehouseLabel runs for pre.
func warehouseLabelWrite(customerSlug string, w core.Warehouse, pre workspace.Precondition) (string, []any) {
	args := []any{w.ID, customerSlug, w.Name, w.DisplayName, w.CredentialFingerprint}
	switch {
	case pre.Set() && pre.Version() == 0:
		// No label yet: only a first one may be written. Any conflict,
		// on the id or the name, is a writer that came first.
		return `INSERT INTO warehouses (id, customer_slug, name, display_name, storage_credential_fingerprint)
			 VALUES ($1, $2, $3, $4, $5)
			 ON CONFLICT DO NOTHING
			 RETURNING version`, args
	case pre.Set():
		return `UPDATE warehouses SET display_name = $4, storage_credential_fingerprint = $5, updated_at = now()
			 WHERE id = $1 AND customer_slug = $2 AND name = $3 AND version = $6
			 RETURNING version`, append(args, pre.Version())
	default:
		return `INSERT INTO warehouses (id, customer_slug, name, display_name, storage_credential_fingerprint)
			 VALUES ($1, $2, $3, $4, $5)
			 ON CONFLICT (id) DO UPDATE SET display_name = EXCLUDED.display_name,
			     storage_credential_fingerprint = EXCLUDED.storage_credential_fingerprint, updated_at = now()
			 WHERE warehouses.customer_slug = EXCLUDED.customer_slug
			 RETURNING version`, args
	}
}

// DeleteWarehouseLabel drops a warehouse's label; with pre set, only the
// label at that version (0: none is there).
func (r *Repository) DeleteWarehouseLabel(ctx context.Context, customerSlug, id string, pre workspace.Precondition) error {
	res, err := r.DB.ExecContext(ctx,
		`DELETE FROM warehouses WHERE customer_slug = $1 AND id = $2 AND (NOT $3 OR version = $4)`,
		customerSlug, id, pre.Set(), pre.Version())
	if err != nil {
		return fmt.Errorf("postgres: delete warehouse label: %w", err)
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 || !pre.Set() {
		return err
	}
	// Nothing deleted under a version: refused unless none is there and
	// none was expected.
	var v int64
	err = r.DB.QueryRowContext(ctx,
		`SELECT version FROM warehouses WHERE customer_slug = $1 AND id = $2`, customerSlug, id).Scan(&v)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("postgres: read warehouse version: %w", err)
	}
	return pre.Check("warehouse", v)
}

// warehouseLabelRefused explains a conditional label write that wrote
// nothing: the label is at another version, or another warehouse's label
// took the name first.
func warehouseLabelRefused(ctx context.Context, tx *sql.Tx, customerSlug, id string, pre workspace.Precondition) error {
	var current int64
	err := tx.QueryRowContext(ctx,
		`SELECT version FROM warehouses WHERE id = $1 AND customer_slug = $2`, id, customerSlug).Scan(&current)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("postgres: read warehouse version: %w", err)
	}
	if err := pre.Check("warehouse", current); err != nil {
		return err
	}
	return workspace.ErrWarehouseAlreadyExists
}
