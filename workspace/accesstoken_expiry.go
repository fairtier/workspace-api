package workspace

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
)

// TokenExpiryThresholds are how long before a workspace-owned token expires
// the workspace is reminded: 14 days (time to plan the replacement) and 3
// days (the last call), longest first.
var TokenExpiryThresholds = []time.Duration{14 * 24 * time.Hour, 3 * 24 * time.Hour}

// tokenExpiryAlertTimeout bounds one reminder's alert beyond its sender's
// own bound (about 10s for the webhook), as AlertQueue does for a run's.
const tokenExpiryAlertTimeout = 30 * time.Second

// tokenExpiryNamespace makes each reminder's notification id from its token
// and threshold (uuid v5), so the reminder is raised once per token and
// threshold across restarts and replicas: the insert is the claim.
var tokenExpiryNamespace = uuid.MustParse("6f1d7c2a-3b4e-5f60-8a9b-0c1d2e3f4a5b")

// TokenExpiryReminder raises a notification for the workspace's
// administrators (AudienceAdmins) before a workspace-owned access token
// expires, and sends the same reminder to the workspace's alert channel
// (Alerts: the failure webhook, when an administrator has set one), since a
// bell nobody opens reaches nobody. A person's token needs no reminder from the
// workspace: its owner sees its expiry on the AI agents page and replaces it
// themselves. A workspace-owned one is usually held by a machine (a CI job, an
// IaC run) that nobody looks at until it fails, so its expiry is the outage
// nobody sees coming (docs/mcp.md § "Tokens the workspace owns").
//
// Each token gets at most one reminder per threshold (TokenExpiryThresholds),
// and only for a threshold it lived past: a token minted for a week never
// hears "14 days". When a pass finds several thresholds crossed (the process
// was down), it raises the nearest one only. A revoked or expired token gets
// none. The alert is sent by the pass that raised the notification, so it
// is sent once too; a receiver that is down costs that alert, as for a
// failed run.
type TokenExpiryReminder struct {
	Slug          string
	Tokens        AccessTokenStore
	Notifications OnceNotifier
	// Alerts is the out-of-band channel; nil sends nothing out.
	Alerts TokenExpiryAlerter
	Logger *slog.Logger
	now    func() time.Time
}

// OnceNotifier raises a notification whose id the caller chose, unless one
// with that id already exists; raised reports whether this call created it.
type OnceNotifier interface {
	NotifyOnce(ctx context.Context, n Notification) (raised bool, err error)
}

var _ OnceNotifier = (*NotificationService)(nil)

func (r *TokenExpiryReminder) clock() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

// Run checks every interval until ctx ends, starting at once.
func (r *TokenExpiryReminder) Run(ctx context.Context, interval time.Duration) {
	if r == nil || r.Tokens == nil || r.Notifications == nil || interval <= 0 {
		return
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		r.RemindOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// RemindOnce runs one pass and reports how many reminders it raised.
func (r *TokenExpiryReminder) RemindOnce(ctx context.Context) int {
	tokens, err := r.Tokens.ListWorkspaceAccessTokens(ctx, r.Slug)
	if err != nil {
		if ctx.Err() == nil {
			r.warn(ctx, "token expiry reminder: list tokens", err)
		}
		return 0
	}
	now := r.clock()
	raised := 0
	for i := range tokens {
		if r.remind(ctx, &tokens[i], now) {
			raised++
		}
	}
	return raised
}

// remind raises t's due reminder, if any, and reports whether this call did.
func (r *TokenExpiryReminder) remind(ctx context.Context, t *AccessToken, now time.Time) bool {
	threshold, due := tokenExpiryThresholdDue(t, now)
	if !due {
		return false
	}
	created, err := r.Notifications.NotifyOnce(ctx, tokenExpiryNotification(t, threshold, now))
	if err != nil && ctx.Err() == nil {
		// created with an error: stored, only the live push failed; the
		// bell's list still shows it.
		r.warn(ctx, "token expiry reminder: notify", err, "token_id", t.ID, "stored", created)
	}
	if !created {
		return false
	}
	if r.Logger != nil {
		r.Logger.InfoContext(ctx, "token expiry reminder raised", "token_id", t.ID,
			"expires_at", t.ExpiresAt, "threshold_days", int(threshold/(24*time.Hour)))
	}
	if r.Alerts != nil {
		e := TokenExpiry{
			CustomerSlug: t.CustomerSlug, TokenID: t.ID, Name: t.Name, Prefix: t.Prefix,
			ExpiresAt: t.ExpiresAt, At: now,
		}
		// Detached and bounded: the notification row is the claim, so an
		// alert cut short by shutdown would never be sent by a later pass.
		actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), tokenExpiryAlertTimeout)
		if err := r.Alerts.AlertTokenExpiry(actx, e); err != nil {
			r.warn(ctx, "token expiry reminder: alert not delivered", err, "token_id", t.ID)
		}
		cancel()
	}
	return true
}

// tokenExpiryThresholdDue picks the nearest threshold t has crossed at now,
// if any: workspace-owned, not revoked, not yet expired, and minted for longer
// than that threshold.
func tokenExpiryThresholdDue(t *AccessToken, now time.Time) (time.Duration, bool) {
	if !t.WorkspaceOwned() || t.RevokedAt != nil || !now.Before(t.ExpiresAt) {
		return 0, false
	}
	left := t.ExpiresAt.Sub(now)
	var due time.Duration
	found := false
	for _, th := range TokenExpiryThresholds {
		if left <= th && t.ExpiresAt.Sub(t.CreatedAt) > th && (!found || th < due) {
			due, found = th, true
		}
	}
	return due, found
}

// tokenExpiryNotification is the reminder for t at threshold. Only
// administrators see it (AudienceAdmins), the same people who list a
// workspace-owned token, so it names the token as the AI agents page does:
// its name and its prefix.
func tokenExpiryNotification(t *AccessToken, threshold time.Duration, now time.Time) Notification {
	when := expiresIn(t.ExpiresAt, now)
	return Notification{
		ID:           tokenExpiryReminderID(t.ID, threshold),
		CustomerSlug: t.CustomerSlug,
		Type:         "info",
		Audience:     AudienceAdmins,
		Title:        fmt.Sprintf("Workspace token %q (%s…) expires %s", t.Name, t.Prefix, when),
		Body: fmt.Sprintf("The workspace-owned access token %q (%s…) expires on %s. "+
			"Whatever uses it, such as a CI job, stops working then. "+
			"Create a replacement on the AI agents page, move the job to it and revoke this one.",
			t.Name, t.Prefix, t.ExpiresAt.UTC().Format("2006-01-02 15:04 UTC")),
		Link: "agents",
	}
}

// tokenExpiryReminderID is the reminder's notification id: the same token
// and threshold always give the same id.
func tokenExpiryReminderID(tokenID string, threshold time.Duration) string {
	return uuid.NewSHA1(tokenExpiryNamespace,
		fmt.Appendf(nil, "access-token-expiry:%s:%d", tokenID, int64(threshold/time.Hour))).String()
}

func (r *TokenExpiryReminder) warn(ctx context.Context, msg string, err error, args ...any) {
	if r.Logger == nil {
		return
	}
	if err != nil {
		args = append(args, "err", err)
	}
	r.Logger.WarnContext(ctx, msg, args...)
}
