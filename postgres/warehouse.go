package postgres

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

var _ workspace.WarehouseLabelStore = (*Repository)(nil)

// ListWarehouseLabels returns the workspace's warehouse display names by
// Lakekeeper warehouse id (migration 000022).
func (r *Repository) ListWarehouseLabels(ctx context.Context, customerSlug string) (map[string]string, error) {
	rows, err := r.DB.QueryContext(ctx,
		`SELECT id, display_name FROM warehouses WHERE customer_slug = $1`, customerSlug)
	if err != nil {
		return nil, fmt.Errorf("postgres: list warehouse labels: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]string{}
	for rows.Next() {
		var id, display string
		if err := rows.Scan(&id, &display); err != nil {
			return nil, fmt.Errorf("postgres: scan warehouse label: %w", err)
		}
		out[id] = display
	}
	return out, rows.Err()
}

// SetWarehouseLabel stores a warehouse's display name. A label under the same
// name with another id belongs to a warehouse that is gone from the catalog
// (deleted and made again outside this service), and is dropped.
func (r *Repository) SetWarehouseLabel(ctx context.Context, customerSlug string, w core.Warehouse) error {
	return r.inTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM warehouses WHERE customer_slug = $1 AND name = $2 AND id <> $3`,
			customerSlug, w.Name, w.ID); err != nil {
			return fmt.Errorf("postgres: drop stale warehouse label: %w", err)
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO warehouses (id, customer_slug, name, display_name)
			 VALUES ($1, $2, $3, $4)
			 ON CONFLICT (id) DO UPDATE SET display_name = EXCLUDED.display_name, updated_at = now()
			 WHERE warehouses.customer_slug = EXCLUDED.customer_slug`,
			w.ID, customerSlug, w.Name, w.DisplayName); err != nil {
			return fmt.Errorf("postgres: set warehouse label: %w", err)
		}
		return nil
	})
}
