package workspace

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

type expiryTokens struct {
	AccessTokenStore
	tokens []AccessToken
	err    error
}

func (s *expiryTokens) ListWorkspaceAccessTokens(_ context.Context, slug string) ([]AccessToken, error) {
	var out []AccessToken
	for _, t := range s.tokens {
		if t.CustomerSlug == slug {
			out = append(out, t)
		}
	}
	return out, s.err
}

type onceBell struct {
	seen  map[string]bool
	sent  []Notification
	fail  bool
	calls int
}

func (b *onceBell) NotifyOnce(_ context.Context, n Notification) (bool, error) {
	b.calls++
	if b.fail {
		return false, errors.New("database down")
	}
	if b.seen == nil {
		b.seen = map[string]bool{}
	}
	if b.seen[n.ID] {
		return false, nil
	}
	b.seen[n.ID] = true
	b.sent = append(b.sent, n)
	return true, nil
}

// recordingAlerts is a TokenExpiryAlerter that keeps what it was sent.
type recordingAlerts struct {
	sent    []TokenExpiry
	ctxErrs []error
	err     error
}

func (a *recordingAlerts) AlertTokenExpiry(ctx context.Context, e TokenExpiry) error {
	a.sent = append(a.sent, e)
	a.ctxErrs = append(a.ctxErrs, ctx.Err())
	return a.err
}

const day = 24 * time.Hour

func TestTokenExpiryReminder(t *testing.T) {
	start := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	revoked := start
	tok := func(id string, kind TokenOwnerKind, lifetime time.Duration) AccessToken {
		return AccessToken{
			ID: id, CustomerSlug: "acme", OwnerKind: kind, Name: "ci " + id, Prefix: "ftw_abcdefgh",
			CreatedAt: start, ExpiresAt: start.Add(lifetime),
		}
	}
	year := tok("year", TokenOwnedByWorkspace, 365*day)
	week := tok("week", TokenOwnedByWorkspace, 7*day)
	short := tok("short", TokenOwnedByWorkspace, 2*day)
	person := tok("person", TokenOwnedByPerson, 20*day)
	gone := tok("gone", TokenOwnedByWorkspace, 20*day)
	gone.RevokedAt = &revoked
	other := tok("other", TokenOwnedByWorkspace, 20*day)
	other.CustomerSlug = "someone-else"

	store := &expiryTokens{tokens: []AccessToken{year, week, short, person, gone, other}}
	bell := &onceBell{}
	alerts := &recordingAlerts{}
	now := start
	r := &TokenExpiryReminder{Slug: "acme", Tokens: store, Notifications: bell, Alerts: alerts, now: func() time.Time { return now }}

	at := func(when time.Time) []string {
		now = when
		before := len(bell.sent)
		r.RemindOnce(context.Background())
		var titles []string
		for _, n := range bell.sent[before:] {
			titles = append(titles, n.Title)
		}
		return titles
	}

	if got := at(start.Add(time.Hour)); len(got) != 0 {
		t.Fatalf("right after minting: %v, want nothing", got)
	}
	// The week token lives past 3 days only; the short one past neither.
	if got := at(week.ExpiresAt.Add(-3 * day)); len(got) != 1 || got[0] != `Workspace token "ci week" (ftw_abcdefgh…) expires in 3 days` {
		t.Fatalf("3 days before the week token expires: %v", got)
	}
	if got := at(week.ExpiresAt.Add(-time.Hour)); len(got) != 0 {
		t.Fatalf("a second pass past the same threshold: %v, want nothing", got)
	}
	if got := at(week.ExpiresAt.Add(time.Hour)); len(got) != 0 {
		t.Fatalf("after expiry: %v, want nothing", got)
	}
	if got := at(year.ExpiresAt.Add(-14*day + time.Minute)); len(got) != 1 || got[0] != `Workspace token "ci year" (ftw_abcdefgh…) expires in 14 days` {
		t.Fatalf("14 days before the year token expires: %v", got)
	}
	if got := at(year.ExpiresAt.Add(-5 * day)); len(got) != 0 {
		t.Fatalf("between the thresholds: %v, want nothing", got)
	}
	if got := at(year.ExpiresAt.Add(-20 * time.Hour)); len(got) != 1 || got[0] != `Workspace token "ci year" (ftw_abcdefgh…) expires in 1 day` {
		t.Fatalf("inside the last day: %v", got)
	}
	for _, n := range bell.sent {
		if n.CustomerSlug != "acme" || n.Link != "agents" || n.Type != "info" || n.Audience != AudienceAdmins ||
			!strings.Contains(n.Body, "(ftw_abcdefgh…)") {
			t.Errorf("notification %+v: want the acme administrators, the agents page and the token's prefix", n)
		}
	}
	if len(bell.sent) != 3 {
		t.Fatalf("raised %d reminders, want 3 (no person's, revoked or other workspace's token)", len(bell.sent))
	}
	// Each reminder raised is alerted once, with what names the token; a
	// pass that raised nothing sends nothing.
	if len(alerts.sent) != 3 {
		t.Fatalf("sent %d alerts, want one per reminder raised (3)", len(alerts.sent))
	}
	first := alerts.sent[0]
	if first.CustomerSlug != "acme" || first.TokenID != "week" || first.Name != "ci week" ||
		first.Prefix != "ftw_abcdefgh" || !first.ExpiresAt.Equal(week.ExpiresAt) || !first.At.Equal(week.ExpiresAt.Add(-3*day)) {
		t.Fatalf("first alert %+v", first)
	}
}

// An alert that cannot be sent does not undo the reminder: it is raised, and
// not alerted or raised again by the next pass.
func TestTokenExpiryReminder_AlertFailure(t *testing.T) {
	start := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	tok := AccessToken{
		ID: "t", CustomerSlug: "acme", OwnerKind: TokenOwnedByWorkspace, Name: "ci", Prefix: "ftw_x",
		CreatedAt: start, ExpiresAt: start.Add(30 * day),
	}
	now := tok.ExpiresAt.Add(-day)
	bell := &onceBell{}
	alerts := &recordingAlerts{err: errors.New("receiver down")}
	r := &TokenExpiryReminder{
		Slug: "acme", Tokens: &expiryTokens{tokens: []AccessToken{tok}}, Notifications: bell, Alerts: alerts,
		now: func() time.Time { return now },
	}
	if n := r.RemindOnce(context.Background()); n != 1 || len(alerts.sent) != 1 {
		t.Fatalf("raised %d, alerted %d: want 1 and 1", n, len(alerts.sent))
	}
	if n := r.RemindOnce(context.Background()); n != 0 || len(alerts.sent) != 1 {
		t.Fatalf("second pass: raised %d, alerted %d: want nothing more", n, len(alerts.sent))
	}
}

// A process down across both thresholds raises the nearest one only.
func TestTokenExpiryReminder_NearestThresholdOnly(t *testing.T) {
	start := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	tok := AccessToken{
		ID: "t", CustomerSlug: "acme", OwnerKind: TokenOwnedByWorkspace, Name: "ci",
		CreatedAt: start, ExpiresAt: start.Add(90 * day),
	}
	bell := &onceBell{}
	now := tok.ExpiresAt.Add(-2 * day)
	r := &TokenExpiryReminder{
		Slug: "acme", Tokens: &expiryTokens{tokens: []AccessToken{tok}}, Notifications: bell,
		now: func() time.Time { return now },
	}
	if n := r.RemindOnce(context.Background()); n != 1 || !strings.Contains(bell.sent[0].Title, "in 2 days") {
		t.Fatalf("raised %d: %+v", n, bell.sent)
	}
	if bell.sent[0].ID != tokenExpiryReminderID("t", 3*day) {
		t.Fatal("the reminder raised is not the 3-day one")
	}
}

func TestTokenExpiryReminder_IDsAreStableAndDistinct(t *testing.T) {
	a, b := tokenExpiryReminderID("x", 14*day), tokenExpiryReminderID("x", 3*day)
	if a != tokenExpiryReminderID("x", 14*day) || a == b || a == tokenExpiryReminderID("y", 14*day) {
		t.Fatalf("ids: %s %s", a, b)
	}
}

func TestTokenExpiryReminder_Failures(t *testing.T) {
	start := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	tok := AccessToken{
		ID: "t", CustomerSlug: "acme", OwnerKind: TokenOwnedByWorkspace, Name: "ci",
		CreatedAt: start, ExpiresAt: start.Add(30 * day),
	}
	now := tok.ExpiresAt.Add(-day)
	clock := func() time.Time { return now }

	bell := &onceBell{}
	r := &TokenExpiryReminder{Slug: "acme", Tokens: &expiryTokens{err: errors.New("down")}, Notifications: bell, now: clock}
	if n := r.RemindOnce(context.Background()); n != 0 || bell.calls != 0 {
		t.Fatalf("list failed: raised %d with %d calls", n, bell.calls)
	}

	// A failed notify is retried by the next pass, not lost.
	bell = &onceBell{fail: true}
	r = &TokenExpiryReminder{Slug: "acme", Tokens: &expiryTokens{tokens: []AccessToken{tok}}, Notifications: bell, now: clock}
	if n := r.RemindOnce(context.Background()); n != 0 {
		t.Fatalf("notify failed: raised %d", n)
	}
	bell.fail = false
	if n := r.RemindOnce(context.Background()); n != 1 {
		t.Fatalf("next pass: raised %d, want 1", n)
	}
}

// The row is the claim, so the alert of a reminder raised as shutdown
// cancels the pass is still sent, under a context of its own.
func TestTokenExpiryReminder_AlertOutlivesCancel(t *testing.T) {
	start := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	tok := AccessToken{
		ID: "t", CustomerSlug: "acme", OwnerKind: TokenOwnedByWorkspace, Name: "ci", Prefix: "ftw_x",
		CreatedAt: start, ExpiresAt: start.Add(30 * day),
	}
	now := tok.ExpiresAt.Add(-day)
	alerts := &recordingAlerts{}
	r := &TokenExpiryReminder{
		Slug: "acme", Tokens: &expiryTokens{tokens: []AccessToken{tok}}, Notifications: &onceBell{}, Alerts: alerts,
		now: func() time.Time { return now },
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if n := r.RemindOnce(ctx); n != 1 || len(alerts.sent) != 1 || alerts.ctxErrs[0] != nil {
		t.Fatalf("raised %d, alerted %d, alert ctx err %v: want 1, 1, a live context", n, len(alerts.sent), alerts.ctxErrs)
	}
}
