package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/fairtier/workspace-api/workspace"
)

func (r *Repository) CreateNotification(ctx context.Context, n *workspace.Notification) error {
	err := r.DB.QueryRowContext(ctx,
		`INSERT INTO notifications (customer_slug, type, title, body, link, audience, read)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)
		 RETURNING id, created_at`,
		n.CustomerSlug, n.Type, n.Title, n.Body, n.Link, audienceOf(n), n.Read,
	).Scan(&n.ID, &n.CreatedAt)
	if err != nil {
		return fmt.Errorf("postgres: create notification: %w", err)
	}
	return nil
}

func (r *Repository) CreateNotificationOnce(ctx context.Context, n *workspace.Notification) (bool, error) {
	err := r.DB.QueryRowContext(ctx,
		`INSERT INTO notifications (id, customer_slug, type, title, body, link, audience, read)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		 ON CONFLICT (id) DO NOTHING
		 RETURNING created_at`,
		n.ID, n.CustomerSlug, n.Type, n.Title, n.Body, n.Link, audienceOf(n), n.Read,
	).Scan(&n.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("postgres: create notification once: %w", err)
	}
	return true, nil
}

// audienceOf is the audience column's value for n: empty is the members'.
func audienceOf(n *workspace.Notification) string {
	if n.Audience == "" {
		return string(workspace.AudienceMembers)
	}
	return string(n.Audience)
}

// audienceArgs is the audiences as the text[] the queries compare with
// ANY: an empty list matches nothing.
func audienceArgs(audiences []workspace.NotificationAudience) []string {
	out := make([]string, len(audiences))
	for i, a := range audiences {
		out[i] = string(a)
	}
	return out
}

func (r *Repository) ListNotifications(ctx context.Context, customerSlug string, audiences []workspace.NotificationAudience, limit int) ([]workspace.Notification, error) {
	rows, err := r.DB.QueryContext(ctx,
		`SELECT id, customer_slug, type, title, body, link, audience, read, created_at
		 FROM notifications
		 WHERE customer_slug = $1 AND audience = ANY($2)
		 ORDER BY created_at DESC
		 LIMIT $3`,
		customerSlug, audienceArgs(audiences), limit,
	)
	if err != nil {
		return nil, fmt.Errorf("postgres: list notifications: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []workspace.Notification
	for rows.Next() {
		var n workspace.Notification
		if err := rows.Scan(&n.ID, &n.CustomerSlug, &n.Type, &n.Title, &n.Body, &n.Link, &n.Audience, &n.Read, &n.CreatedAt); err != nil {
			return nil, fmt.Errorf("postgres: scan notification: %w", err)
		}
		out = append(out, n)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("postgres: iterate notifications: %w", err)
	}
	return out, nil
}

func (r *Repository) UnreadCount(ctx context.Context, customerSlug string, audiences []workspace.NotificationAudience) (int, error) {
	var count int
	err := r.DB.QueryRowContext(ctx,
		`SELECT count(*) FROM notifications WHERE customer_slug = $1 AND audience = ANY($2) AND NOT read`,
		customerSlug, audienceArgs(audiences),
	).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("postgres: unread count: %w", err)
	}
	return count, nil
}

func (r *Repository) MarkRead(ctx context.Context, customerSlug string, audiences []workspace.NotificationAudience, id string) error {
	res, err := r.DB.ExecContext(ctx,
		`UPDATE notifications SET read = TRUE WHERE id = $1 AND customer_slug = $2 AND audience = ANY($3)`,
		id, customerSlug, audienceArgs(audiences),
	)
	if err != nil {
		return fmt.Errorf("postgres: mark notification read: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("postgres: rows affected: %w", err)
	}
	if n == 0 {
		return workspace.ErrNotificationNotFound
	}
	return nil
}

func (r *Repository) MarkAllRead(ctx context.Context, customerSlug string, audiences []workspace.NotificationAudience) error {
	_, err := r.DB.ExecContext(ctx,
		`UPDATE notifications SET read = TRUE WHERE customer_slug = $1 AND audience = ANY($2) AND NOT read`,
		customerSlug, audienceArgs(audiences),
	)
	if err != nil {
		return fmt.Errorf("postgres: mark all notifications read: %w", err)
	}
	return nil
}
