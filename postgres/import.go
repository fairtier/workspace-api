package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/fairtier/workspace-api/workspace"
)

// Hydration writes (control-plane/workspace-split Phase 3B): unlike the
// Create* pair, these insert the id the caller supplies instead of letting
// Postgres mint one, so a box importing its Gitea repo keeps the ids the
// rendered files carry — the same ids the dlt-worker's run rows and the
// central cache use. See workspace/pipelinemirror_import.go.

// ImportPipeline inserts a pipeline with its id preserved.
func (r *Repository) ImportPipeline(ctx context.Context, p *workspace.Pipeline) error {
	if p.DisplayName == "" {
		p.DisplayName = p.Name
	}
	encCreds, err := r.encryptCredentials(emptyJSONObject(workspace.StoredCredentials(p.SourceType, p.SourceCredentials)))
	if err != nil {
		return fmt.Errorf("postgres: encrypt credentials: %w", err)
	}

	// A file without an id gets one minted here (and, without a dlt_name,
	// the dlt name that id gives it, migration 000013's trigger).
	err = r.DB.QueryRowContext(ctx,
		`INSERT INTO pipelines (id, customer_slug, name, display_name, source_type, source_config, source_credentials, dataset_name, schedule, write_disposition, merge_strategy, credentials_external, enabled, created_at, updated_at, dlt_name, destination_unverified, unresolved_connection, connection_id)
		 VALUES (COALESCE(NULLIF($1, '')::uuid, gen_random_uuid()), $2, $3, $17, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, NULLIF($15, ''), $16, $18, `+connectionOf("$2", "$19")+`)
		 RETURNING id, dlt_name, COALESCE(connection_id, ''), version`,
		string(p.ID), p.CustomerSlug, p.Name, p.SourceType, p.SourceConfig, encCreds,
		p.DatasetName, p.Schedule, p.WriteDisposition, p.MergeStrategy,
		p.CredentialsExternal, p.Enabled, p.CreatedAt, p.UpdatedAt, p.DltName, p.DestinationUnverified, p.DisplayName,
		p.UnresolvedConnection, workspace.CredentialConnectionRef(p.SourceType, p.SourceCredentials),
	).Scan(&p.ID, &p.DltName, &p.ConnectionID, &p.Version)
	if err != nil {
		if isUniqueViolation(err) {
			return workspace.ErrPipelineAlreadyExists
		}
		if isConnectionGone(err) {
			return workspace.ErrConnectionGone
		}
		return fmt.Errorf("postgres: import pipeline: %w", err)
	}
	return nil
}

// ImportTransformation inserts a transformation with its id preserved, or a
// minted one for a file without an id (t.ID is set either way). Git
// credentials are never rendered into the repo, so an imported row has none.
func (r *Repository) ImportTransformation(ctx context.Context, t *workspace.Transformation) error {
	if t.DisplayName == "" {
		t.DisplayName = t.Name
	}
	encCreds, err := r.encryptCredentials(emptyJSONObject(t.GitCredentials))
	if err != nil {
		return fmt.Errorf("postgres: encrypt credentials: %w", err)
	}

	schemas, err := marshalSchemas(t.Schemas)
	if err != nil {
		return err
	}

	err = r.DB.QueryRowContext(ctx,
		`INSERT INTO transformations (id, customer_slug, name, display_name, repo_url, repo_ref, git_credentials, schedule, trigger_after_pipeline_id, dbt_selector, enabled, created_at, updated_at, schemas)
		 VALUES (COALESCE(NULLIF($1, '')::uuid, gen_random_uuid()), $2, $3, $14, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
		 RETURNING id, version`,
		string(t.ID), t.CustomerSlug, t.Name, t.RepoURL, t.RepoRef, encCreds,
		t.Schedule, nullUUID(string(t.TriggerAfterPipelineID)), t.DBTSelector, t.Enabled,
		t.CreatedAt, t.UpdatedAt, schemas, t.DisplayName,
	).Scan(&t.ID, &t.Version)
	if err != nil {
		if isUniqueViolation(err) {
			return workspace.ErrTransformationAlreadyExists
		}
		return fmt.Errorf("postgres: import transformation: %w", err)
	}
	return nil
}

// ImportWorkflow inserts a workflow and its steps with the workflow's id
// preserved — a definition file adopted from the repo keeps the id it
// carries, or the one the adopt pass minted for a file written without one.
func (r *Repository) ImportWorkflow(ctx context.Context, w *workspace.Workflow) error {
	if w.DisplayName == "" {
		w.DisplayName = w.Name
	}
	return r.inTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO workflows (id, customer_slug, name, display_name, description, schedule, enabled, created_at, updated_at)
			 VALUES ($1, $2, $3, $9, $4, $5, $6, $7, $8)`,
			w.ID, w.CustomerSlug, w.Name, w.Description, w.Schedule, w.Enabled, w.CreatedAt, w.UpdatedAt, w.DisplayName,
		)
		if err != nil {
			if isUniqueViolation(err) {
				return workspace.ErrWorkflowAlreadyExists
			}
			return fmt.Errorf("postgres: import workflow: %w", err)
		}
		if err := insertWorkflowSteps(ctx, tx, w.ID, w.Steps); err != nil {
			return err
		}
		return readWorkflowVersion(ctx, tx, w)
	})
}

// emptyJSONObject defaults absent credentials to "{}" — the credential
// columns are NOT NULL, and an imported row never carries any.
func emptyJSONObject(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return json.RawMessage("{}")
	}
	return raw
}
