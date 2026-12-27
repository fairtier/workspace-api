package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/fairtier/workspace-api/workspace"
)

// The audit trail's store (migration 000025). Rows are append-only, which a
// trigger enforces: a completion may change only what CompleteAuditEvent
// writes, and only the retention sweep, with fairtier.audit_prune set in its
// own transaction, may delete. Text arrays cross the driver as JSON, so no
// array codec is needed under database/sql.

var _ workspace.AuditLog = (*Repository)(nil)

const auditColumns = `id, customer_slug, COALESCE(parent_id::text, ''), occurred_at, finished_at,
	category, action, procedure, outcome, error_code,
	actor_kind, actor_id, actor_label, credential_kind, credential_id, credential_label,
	client, user_agent, COALESCE(host(client_ip), ''), trace_id, correlation_id,
	resource_kind, resource_name, resource_uid, COALESCE(version_before, ''), COALESCE(version_after, ''),
	array_to_json(commits)::text, detail::text`

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func clientIP(a netip.Addr) any {
	if !a.IsValid() {
		return nil
	}
	return a.String()
}

func jsonText(v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func (r *Repository) InsertAuditEvent(ctx context.Context, ev *workspace.AuditEvent) error {
	commits, err := jsonText(nonNilStrings(ev.Commits))
	if err != nil {
		return fmt.Errorf("postgres: encode audit commits: %w", err)
	}
	detail, err := jsonText(ev.Detail)
	if err != nil {
		return fmt.Errorf("postgres: encode audit detail: %w", err)
	}
	_, err = r.DB.ExecContext(ctx,
		`INSERT INTO audit_events (id, customer_slug, parent_id, occurred_at, finished_at,
			category, action, procedure, outcome, error_code,
			actor_kind, actor_id, actor_label, credential_kind, credential_id, credential_label,
			client, user_agent, client_ip, trace_id, correlation_id,
			resource_kind, resource_name, resource_uid, version_before, version_after, commits, detail)
		 VALUES ($1, $2, $3::uuid, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16,
			$17, $18, $19::inet, $20, $21, $22, $23, $24, $25, $26,
			ARRAY(SELECT jsonb_array_elements_text($27::jsonb)), $28::jsonb)`,
		ev.ID, ev.CustomerSlug, nullIfEmpty(ev.ParentID), ev.OccurredAt, ev.FinishedAt,
		string(ev.Category), ev.Action, ev.Procedure, string(ev.Outcome), ev.ErrorCode,
		ev.Actor.Kind, ev.Actor.ID, ev.Actor.Label, ev.Actor.CredentialKind, ev.Actor.CredentialID, ev.Actor.CredentialLabel,
		ev.Actor.Client, ev.Actor.UserAgent, clientIP(ev.Actor.ClientIP), ev.TraceID, ev.Actor.CorrelationID,
		ev.ResourceKind, ev.ResourceName, ev.ResourceUID, nullIfEmpty(ev.VersionBefore), nullIfEmpty(ev.VersionAfter),
		commits, detail,
	)
	if err != nil {
		return fmt.Errorf("postgres: insert audit event: %w", err)
	}
	return nil
}

func nonNilStrings(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

func (r *Repository) CompleteAuditEvent(ctx context.Context, c workspace.AuditCompletion) error {
	commits, err := jsonText(nonNilStrings(c.Commits))
	if err != nil {
		return fmt.Errorf("postgres: encode audit commits: %w", err)
	}
	detail, err := jsonText(c.Detail)
	if err != nil {
		return fmt.Errorf("postgres: encode audit detail: %w", err)
	}
	res, err := r.DB.ExecContext(ctx,
		`UPDATE audit_events SET outcome = $2, error_code = $3, finished_at = $4,
			resource_name = $5, resource_uid = $6, version_before = $7, version_after = $8,
			commits = ARRAY(SELECT jsonb_array_elements_text($9::jsonb)), detail = $10::jsonb
		 WHERE id = $1 AND outcome = 'pending'`,
		c.ID, string(c.Outcome), c.ErrorCode, c.FinishedAt, c.ResourceName, c.ResourceUID,
		nullIfEmpty(c.VersionBefore), nullIfEmpty(c.VersionAfter), commits, detail,
	)
	if err != nil {
		return fmt.Errorf("postgres: complete audit event: %w", err)
	}
	if n, err := res.RowsAffected(); err == nil && n == 0 {
		// Already called unknown by the sweep, or never begun.
		return fmt.Errorf("postgres: complete audit event %s: no pending row", c.ID)
	}
	return nil
}

func (r *Repository) GetAuditEvent(ctx context.Context, customerSlug, id string) (*workspace.AuditEvent, error) {
	if !validUUID(id) {
		return nil, workspace.ErrAuditEventNotFound
	}
	row := r.DB.QueryRowContext(ctx, `SELECT `+auditColumns+` FROM audit_events WHERE customer_slug = $1 AND id = $2`, customerSlug, id)
	ev, err := scanAuditEvent(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, workspace.ErrAuditEventNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("postgres: get audit event: %w", err)
	}
	return ev, nil
}

// validUUID keeps a malformed id from reaching a uuid comparison, which
// Postgres answers with an error rather than no row.
func validUUID(s string) bool {
	_, err := uuid.Parse(s)
	return err == nil && len(s) == 36
}

// auditFilter builds a WHERE clause and its arguments.
type auditFilter struct {
	where []string
	args  []any
}

func (f *auditFilter) arg(v any) string {
	f.args = append(f.args, v)
	return fmt.Sprintf("$%d", len(f.args))
}

// eq adds column = v when v is set.
func (f *auditFilter) eq(column, v string) {
	if v != "" {
		f.where = append(f.where, column+" = "+f.arg(v))
	}
}

// in is "column IN (the strings)", the list passed as one JSON argument.
func (f *auditFilter) in(column string, vs []string) string {
	raw, _ := json.Marshal(nonNilStrings(vs))
	return column + " IN (SELECT jsonb_array_elements_text(" + f.arg(string(raw)) + "::jsonb))"
}

func auditQueryFilter(q workspace.AuditQuery) (*auditFilter, error) {
	f := &auditFilter{where: []string{"customer_slug = $1"}, args: []any{q.CustomerSlug}}
	if q.Before != "" {
		if !validUUID(q.Before) {
			return nil, workspace.ErrInvalidPageToken
		}
		f.where = append(f.where, "id < "+f.arg(q.Before)+"::uuid")
	}
	f.eq("resource_kind", q.ResourceKind)
	f.eq("resource_name", q.ResourceName)
	f.eq("resource_uid", q.ResourceUID)
	f.eq("actor_id", q.ActorID)
	f.eq("credential_id", q.CredentialID)
	if len(q.Categories) > 0 {
		cats := make([]string, len(q.Categories))
		for i, c := range q.Categories {
			cats[i] = string(c)
		}
		f.where = append(f.where, f.in("category", cats))
	}
	if !q.Since.IsZero() {
		f.where = append(f.where, "occurred_at >= "+f.arg(q.Since))
	}
	if !q.Until.IsZero() {
		f.where = append(f.where, "occurred_at < "+f.arg(q.Until))
	}
	if v := q.VisibleTo; v != nil {
		f.where = append(f.where, "(category IN ('change', 'system') OR "+f.in("actor_id", v.ActorIDs)+" OR "+f.in("credential_id", v.CredentialIDs)+")")
	}
	return f, nil
}

func (r *Repository) ListAuditEvents(ctx context.Context, q workspace.AuditQuery) ([]workspace.AuditEvent, error) {
	f, err := auditQueryFilter(q)
	if err != nil {
		return nil, err
	}
	limit := q.Limit
	if limit <= 0 || limit > 500 {
		limit = 500
	}
	rows, err := r.DB.QueryContext(ctx,
		`SELECT `+auditColumns+` FROM audit_events WHERE `+strings.Join(f.where, " AND ")+
			` ORDER BY id DESC LIMIT `+f.arg(limit), f.args...)
	if err != nil {
		return nil, fmt.Errorf("postgres: list audit events: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []workspace.AuditEvent
	for rows.Next() {
		ev, err := scanAuditEvent(rows)
		if err != nil {
			return nil, fmt.Errorf("postgres: scan audit event: %w", err)
		}
		out = append(out, *ev)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: iterate audit events: %w", err)
	}
	return out, nil
}

func scanAuditEvent(s rowScanner) (*workspace.AuditEvent, error) {
	var (
		ev               workspace.AuditEvent
		finished         sql.NullTime
		category, out    string
		ip               string
		commits, details string
	)
	err := s.Scan(&ev.ID, &ev.CustomerSlug, &ev.ParentID, &ev.OccurredAt, &finished,
		&category, &ev.Action, &ev.Procedure, &out, &ev.ErrorCode,
		&ev.Actor.Kind, &ev.Actor.ID, &ev.Actor.Label, &ev.Actor.CredentialKind, &ev.Actor.CredentialID, &ev.Actor.CredentialLabel,
		&ev.Actor.Client, &ev.Actor.UserAgent, &ip, &ev.TraceID, &ev.Actor.CorrelationID,
		&ev.ResourceKind, &ev.ResourceName, &ev.ResourceUID, &ev.VersionBefore, &ev.VersionAfter,
		&commits, &details)
	if err != nil {
		return nil, err
	}
	ev.Category, ev.Outcome = workspace.AuditCategory(category), workspace.AuditOutcome(out)
	if finished.Valid {
		t := finished.Time
		ev.FinishedAt = &t
	}
	if ip != "" {
		ev.Actor.ClientIP, _ = netip.ParseAddr(ip)
	}
	if err := json.Unmarshal([]byte(commits), &ev.Commits); err != nil {
		return nil, fmt.Errorf("decode commits: %w", err)
	}
	if err := json.Unmarshal([]byte(details), &ev.Detail); err != nil {
		return nil, fmt.Errorf("decode detail: %w", err)
	}
	return &ev, nil
}

func (r *Repository) KnownAuditCommits(ctx context.Context, customerSlug string, shas []string) (map[string]bool, error) {
	known := map[string]bool{}
	if len(shas) == 0 {
		return known, nil
	}
	raw, err := jsonText(shas)
	if err != nil {
		return nil, err
	}
	rows, err := r.DB.QueryContext(ctx,
		`SELECT DISTINCT c FROM audit_events, unnest(commits) AS c
		 WHERE customer_slug = $1
		   AND commits && ARRAY(SELECT jsonb_array_elements_text($2::jsonb))
		   AND c IN (SELECT jsonb_array_elements_text($2::jsonb))`,
		customerSlug, raw)
	if err != nil {
		return nil, fmt.Errorf("postgres: known audit commits: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			return nil, fmt.Errorf("postgres: scan known commit: %w", err)
		}
		known[c] = true
	}
	return known, rows.Err()
}

// auditPruneBatch bounds one delete, so the sweep never holds a long lock.
const auditPruneBatch = 5000

// PruneAuditEvents deletes, in batches, the access events older than
// AccessDays, the others older than Days, and then the oldest rows above
// MaxRows (access events first). The pusher records (git_pushes,
// git_push_events) older than Days go with them; they are not counted in
// what it returns.
func (r *Repository) PruneAuditEvents(ctx context.Context, ret workspace.AuditRetention, now time.Time) (int64, error) {
	var total int64
	if ret.AccessDays > 0 {
		n, err := r.pruneOlder(ctx, "category = 'access'", now.AddDate(0, 0, -ret.AccessDays))
		if total += n; err != nil {
			return total, err
		}
	}
	if ret.Days > 0 {
		n, err := r.pruneOlder(ctx, "category <> 'access'", now.AddDate(0, 0, -ret.Days))
		if total += n; err != nil {
			return total, err
		}
		if _, err := r.pruneGitPushes(ctx, now.AddDate(0, 0, -ret.Days)); err != nil {
			return total, err
		}
	}
	if ret.MaxRows <= 0 {
		return total, nil
	}
	// Above the cap the oldest access events go first, then the oldest of
	// the rest.
	for _, which := range []string{"category = 'access'", "TRUE"} {
		n, done, err := r.pruneToCap(ctx, which, ret.MaxRows)
		if total += n; err != nil || done {
			return total, err
		}
	}
	return total, nil
}

// pruneOlder deletes the rows of which older than before, batch by batch.
func (r *Repository) pruneOlder(ctx context.Context, which string, before time.Time) (int64, error) {
	var total int64
	for {
		n, err := r.pruneBatch(ctx, "audit_events", `SELECT id FROM audit_events WHERE `+which+` AND occurred_at < $1 ORDER BY occurred_at LIMIT `+fmt.Sprint(auditPruneBatch), before)
		total += n
		if err != nil || n < auditPruneBatch {
			return total, err
		}
	}
}

// pruneToCap deletes the oldest rows of which until the table is at most
// maxRows; done when it is, false when which has nothing left to give.
func (r *Repository) pruneToCap(ctx context.Context, which string, maxRows int64) (total int64, done bool, err error) {
	for {
		var count int64
		if err := r.DB.QueryRowContext(ctx, `SELECT count(*) FROM audit_events`).Scan(&count); err != nil {
			return total, false, fmt.Errorf("postgres: count audit events: %w", err)
		}
		over := count - maxRows
		if over <= 0 {
			return total, true, nil
		}
		n, err := r.pruneBatch(ctx, "audit_events", `SELECT id FROM audit_events WHERE `+which+` AND outcome <> 'pending' ORDER BY occurred_at LIMIT $1`, min(over, auditPruneBatch))
		total += n
		if err != nil || n == 0 {
			return total, false, err
		}
	}
}

// pruneBatch deletes the rows of table (audit_events, git_pushes,
// git_push_events) the select names, in one transaction that may delete
// (fairtier.audit_prune).
func (r *Repository) pruneBatch(ctx context.Context, table, sel string, args ...any) (int64, error) {
	tx, err := r.DB.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("postgres: prune %s: %w", table, err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `SET LOCAL fairtier.audit_prune = 'on'`); err != nil {
		return 0, fmt.Errorf("postgres: prune %s: %w", table, err)
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM `+table+` WHERE id IN (`+sel+`)`, args...)
	if err != nil {
		return 0, fmt.Errorf("postgres: prune %s: %w", table, err)
	}
	n, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("postgres: prune %s: %w", table, err)
	}
	return n, nil
}

func (r *Repository) ExpirePendingAuditEvents(ctx context.Context, olderThan time.Time) (int64, error) {
	res, err := r.DB.ExecContext(ctx,
		`UPDATE audit_events SET outcome = 'unknown', finished_at = now()
		 WHERE outcome = 'pending' AND occurred_at < $1`, olderThan)
	if err != nil {
		return 0, fmt.Errorf("postgres: expire pending audit events: %w", err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// auditResourceTables are the tables whose name column is a resource's slug.
var auditResourceTables = map[string]string{
	"pipeline":       "pipelines",
	"transformation": "transformations",
	"workflow":       "workflows",
	"connection":     "connections",
	"warehouse":      "warehouses",
}

// AuditResourceName is the slug of the resource with that uid (an archived
// pipeline's too), or "" when there is none.
func (r *Repository) AuditResourceName(ctx context.Context, customerSlug, kind, uid string) (string, error) {
	table, ok := auditResourceTables[kind]
	if !ok || uid == "" {
		return "", nil
	}
	var name string
	err := r.DB.QueryRowContext(ctx,
		`SELECT name FROM `+table+` WHERE customer_slug = $1 AND id::text = $2`, customerSlug, uid).Scan(&name)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("postgres: audit resource name: %w", err)
	}
	return name, nil
}
