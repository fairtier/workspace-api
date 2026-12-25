package postgres

import (
	"context"
	"fmt"

	"github.com/fairtier/workspace-api/workspace"
)

// Phase 2B (adopt-on-drift) ownership flips — see
// workspace.PipelineCredentialOwnershipStore.
var _ workspace.PipelineCredentialOwnershipStore = (*Repository)(nil)

// SetPipelineCredentialsExternal flips the externally-managed flag on a
// pipeline's credentials, with the blob SHA of the box-managed file ("" when
// the flag is cleared).
func (r *Repository) SetPipelineCredentialsExternal(ctx context.Context, id workspace.PipelineID, external bool, blobSHA string) error {
	if !external {
		blobSHA = ""
	}
	res, err := r.DB.ExecContext(ctx,
		`UPDATE pipelines SET credentials_external = $2, credentials_external_sha = $3 WHERE id = $1`,
		id, external, blobSHA,
	)
	if err != nil {
		return fmt.Errorf("postgres: set credentials external: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return workspace.ErrPipelineNotFound
	}
	return nil
}

// SetPipelineUnresolvedConnection records the connection a pipeline's file
// names that the workspace does not have, or clears it with "".
func (r *Repository) SetPipelineUnresolvedConnection(ctx context.Context, id workspace.PipelineID, name string) error {
	res, err := r.DB.ExecContext(ctx,
		`UPDATE pipelines SET unresolved_connection = $2 WHERE id = $1`,
		id, name,
	)
	if err != nil {
		return fmt.Errorf("postgres: set unresolved connection: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return workspace.ErrPipelineNotFound
	}
	return nil
}

// DeletePipelineCredentialRender drops the render bookkeeping row — the
// reclaim half: with the row gone the next converge re-renders the file
// unconditionally, overwriting the foreign commit.
func (r *Repository) DeletePipelineCredentialRender(ctx context.Context, id workspace.PipelineID) error {
	_, err := r.DB.ExecContext(ctx,
		`DELETE FROM pipeline_credential_renders WHERE pipeline_id = $1`,
		id,
	)
	if err != nil {
		return fmt.Errorf("postgres: delete credential render: %w", err)
	}
	return nil
}

// MarkPipelineDefinitionRefused stamps the refused blob sha without touching
// the last-render bookkeeping. The row must exist (the adopt pass only acts
// on tracked renders).
func (r *Repository) MarkPipelineDefinitionRefused(ctx context.Context, id workspace.PipelineID, refusedSHA string) error {
	_, err := r.DB.ExecContext(ctx,
		`UPDATE pipeline_definition_renders SET refused_blob_sha = $2, updated_at = now() WHERE pipeline_id = $1`,
		id, refusedSHA,
	)
	if err != nil {
		return fmt.Errorf("postgres: mark definition refused: %w", err)
	}
	return nil
}

var _ workspace.PipelineRenderPendingStore = (*Repository)(nil)

// MarkPipelineCredentialsRenderPending marks a pipeline whose credential file
// an attached connection has not reached yet (migration 000023).
func (r *Repository) MarkPipelineCredentialsRenderPending(ctx context.Context, id workspace.PipelineID) error {
	if _, err := r.DB.ExecContext(ctx,
		`UPDATE pipelines SET credentials_render_pending = true WHERE id = $1`, id); err != nil {
		return fmt.Errorf("postgres: mark credentials render pending: %w", err)
	}
	return nil
}

// PipelineCredentialsRenderPending reports whether a pipeline of the
// workspace is marked, archived ones included (an attach may precede an
// archive; the converge clears both alike).
func (r *Repository) PipelineCredentialsRenderPending(ctx context.Context, customerSlug string) (bool, error) {
	var pending bool
	if err := r.DB.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM pipelines WHERE customer_slug = $1 AND credentials_render_pending)`,
		customerSlug).Scan(&pending); err != nil {
		return false, fmt.Errorf("postgres: read credentials render pending: %w", err)
	}
	return pending, nil
}

// ClearPipelineCredentialsRenderPending clears the workspace's marks.
func (r *Repository) ClearPipelineCredentialsRenderPending(ctx context.Context, customerSlug string) error {
	if _, err := r.DB.ExecContext(ctx,
		`UPDATE pipelines SET credentials_render_pending = false
		  WHERE customer_slug = $1 AND credentials_render_pending`, customerSlug); err != nil {
		return fmt.Errorf("postgres: clear credentials render pending: %w", err)
	}
	return nil
}
