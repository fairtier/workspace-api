package postgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/fairtier/workspace-api/workspace"
)

// The audit trail's store against a real database (TEST_DATABASE_URL): the
// append-only rules live in a trigger, and only Postgres can show that they
// hold.

type auditFixture struct {
	db   *sql.DB
	r    *Repository
	slug string
}

func newAuditFixture(t *testing.T, prefix string) *auditFixture {
	t.Helper()
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	f := &auditFixture{db: db, r: &Repository{DB: db}, slug: fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())}
	t.Cleanup(func() { f.purge(t) })
	return f
}

// purge deletes the fixture's rows the only way the trigger allows.
func (f *auditFixture) purge(t *testing.T) {
	t.Helper()
	tx, err := f.db.Begin()
	if err != nil {
		t.Errorf("purge: %v", err)
		return
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`SET LOCAL fairtier.audit_prune = 'on'`); err != nil {
		t.Errorf("purge: %v", err)
		return
	}
	if _, err := tx.Exec(`DELETE FROM audit_events WHERE customer_slug = $1`, f.slug); err != nil {
		t.Errorf("purge: %v", err)
		return
	}
	if err := tx.Commit(); err != nil {
		t.Errorf("purge: %v", err)
	}
}

func (f *auditFixture) event(category workspace.AuditCategory, occurred time.Time) *workspace.AuditEvent {
	id, _ := uuid.NewV7()
	return &workspace.AuditEvent{
		ID: id.String(), CustomerSlug: f.slug, OccurredAt: occurred, Category: category,
		Action: "pipeline.update", Procedure: "/pipeline.v1.PipelineService/UpdatePipeline", Outcome: workspace.AuditPending,
		Actor: workspace.AuditActor{
			Kind: workspace.AuditActorPerson, ID: "sub-1", Label: "Jana", CredentialKind: workspace.AuditCredSignIn,
			Client: workspace.AuditClientConsole, ClientIP: netip.MustParseAddr("192.0.2.7"),
		},
		ResourceKind: "pipeline", ResourceName: "orders", VersionBefore: "41",
		Detail: workspace.AuditDetail{Fields: []string{"schedule"}},
	}
}

func (f *auditFixture) insert(t *testing.T, ev *workspace.AuditEvent) {
	t.Helper()
	if err := f.r.InsertAuditEvent(context.Background(), ev); err != nil {
		t.Fatalf("insert: %v", err)
	}
}

func (f *auditFixture) exists(t *testing.T, id string) bool {
	t.Helper()
	_, err := f.r.GetAuditEvent(context.Background(), f.slug, id)
	if err != nil && err != workspace.ErrAuditEventNotFound {
		t.Fatal(err)
	}
	return err == nil
}

func TestAudit_RoundTrip(t *testing.T) {
	ctx := context.Background()
	f := newAuditFixture(t, "audit-rt")
	ev := f.event(workspace.AuditChange, time.Now())
	f.insert(t, ev)
	if err := f.r.CompleteAuditEvent(ctx, workspace.AuditCompletion{
		ID: ev.ID, Outcome: workspace.AuditOK, FinishedAt: time.Now(), ResourceName: "orders", ResourceUID: "u-1",
		VersionBefore: "41", VersionAfter: "42", Commits: []string{"abc123"},
		Detail: workspace.AuditDetail{Fields: []string{"schedule"}, Files: []workspace.AuditFile{{Repo: "pipelines", Path: "pipelines/orders.yaml", Commit: "abc123"}}},
	}); err != nil {
		t.Fatal(err)
	}
	got, err := f.r.GetAuditEvent(ctx, f.slug, ev.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Outcome != workspace.AuditOK || got.VersionAfter != "42" || got.ResourceUID != "u-1" || got.FinishedAt == nil ||
		len(got.Commits) != 1 || got.Commits[0] != "abc123" || got.Actor.ClientIP.String() != "192.0.2.7" ||
		len(got.Detail.Files) != 1 || got.Actor.Label != "Jana" {
		t.Fatalf("round trip lost something: %+v", got)
	}
	known, err := f.r.KnownAuditCommits(ctx, f.slug, []string{"abc123", "def456"})
	if err != nil {
		t.Fatal(err)
	}
	if !known["abc123"] || known["def456"] {
		t.Fatalf("known commits = %v", known)
	}
	if other, _ := f.r.KnownAuditCommits(ctx, "someone-else", []string{"abc123"}); other["abc123"] {
		t.Fatal("a commit is known to another workspace")
	}
	if _, err := f.r.GetAuditEvent(ctx, "someone-else", ev.ID); err != workspace.ErrAuditEventNotFound {
		t.Fatalf("another workspace read the event: %v", err)
	}
	if _, err := f.r.GetAuditEvent(ctx, f.slug, "not-a-uuid"); err != workspace.ErrAuditEventNotFound {
		t.Fatalf("malformed id: %v", err)
	}
}

func TestAudit_AppendOnly(t *testing.T) {
	ctx := context.Background()
	f := newAuditFixture(t, "audit-ao")
	pending := f.event(workspace.AuditChange, time.Now())
	f.insert(t, pending)

	// An identity column of a pending row.
	for _, q := range []string{
		`UPDATE audit_events SET actor_id = 'someone-else' WHERE id = $1`,
		`UPDATE audit_events SET occurred_at = now() - interval '1 day' WHERE id = $1`,
		`UPDATE audit_events SET action = 'pipeline.delete' WHERE id = $1`,
		`UPDATE audit_events SET customer_slug = 'other' WHERE id = $1`,
	} {
		if _, err := f.db.ExecContext(ctx, q, pending.ID); err == nil || !strings.Contains(err.Error(), "append-only") {
			t.Errorf("%s: err = %v, want the trigger's refusal", q, err)
		}
	}
	// A completion must end the event, and TRUNCATE skips row triggers.
	for _, q := range []string{
		`UPDATE audit_events SET finished_at = now() WHERE id = $1`,
		`TRUNCATE audit_events`,
	} {
		args := []any{pending.ID}
		if !strings.Contains(q, "$1") {
			args = nil
		}
		if _, err := f.db.ExecContext(ctx, q, args...); err == nil || !strings.Contains(err.Error(), "append-only") {
			t.Errorf("%s: err = %v, want the trigger's refusal", q, err)
		}
	}
	// A completion is allowed once.
	if err := f.r.CompleteAuditEvent(ctx, workspace.AuditCompletion{ID: pending.ID, Outcome: workspace.AuditOK, FinishedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	// A finished row is final, even for the completion's own columns.
	if _, err := f.db.ExecContext(ctx, `UPDATE audit_events SET outcome = 'failed' WHERE id = $1`, pending.ID); err == nil {
		t.Error("a finished row was updated")
	}
	if err := f.r.CompleteAuditEvent(ctx, workspace.AuditCompletion{ID: pending.ID, Outcome: workspace.AuditFailed, FinishedAt: time.Now()}); err == nil {
		t.Error("a finished row was completed twice")
	}
	// DELETE without the sweep's session flag.
	if _, err := f.db.ExecContext(ctx, `DELETE FROM audit_events WHERE id = $1`, pending.ID); err == nil || !strings.Contains(err.Error(), "append-only") {
		t.Errorf("delete: err = %v, want the trigger's refusal", err)
	}
	if !f.exists(t, pending.ID) {
		t.Fatal("the row is gone")
	}
}

func TestAudit_PendingBecomesUnknown(t *testing.T) {
	ctx := context.Background()
	f := newAuditFixture(t, "audit-pend")
	old := f.event(workspace.AuditChange, time.Now().Add(-20*time.Minute))
	fresh := f.event(workspace.AuditChange, time.Now())
	f.insert(t, old)
	f.insert(t, fresh)
	sw := &workspace.AuditSweeper{Log: f.r, Retention: workspace.AuditRetention{}}
	sw.SweepOnce(ctx)
	got, _ := f.r.GetAuditEvent(ctx, f.slug, old.ID)
	if got.Outcome != workspace.AuditUnknown || got.FinishedAt == nil {
		t.Fatalf("a pending row 20 minutes old is %s", got.Outcome)
	}
	got, _ = f.r.GetAuditEvent(ctx, f.slug, fresh.ID)
	if got.Outcome != workspace.AuditPending {
		t.Fatalf("a fresh pending row is %s", got.Outcome)
	}
	// The completion that comes too late finds no pending row.
	if err := f.r.CompleteAuditEvent(ctx, workspace.AuditCompletion{ID: old.ID, Outcome: workspace.AuditOK, FinishedAt: time.Now()}); err == nil {
		t.Fatal("an unknown row was completed")
	}
}

func TestAudit_Retention(t *testing.T) {
	ctx := context.Background()
	f := newAuditFixture(t, "audit-ret")
	now := time.Now()
	access91 := f.event(workspace.AuditAccess, now.AddDate(0, 0, -91))
	access89 := f.event(workspace.AuditAccess, now.AddDate(0, 0, -89))
	change91 := f.event(workspace.AuditChange, now.AddDate(0, 0, -91))
	change401 := f.event(workspace.AuditSystem, now.AddDate(0, 0, -401))
	for _, ev := range []*workspace.AuditEvent{access91, access89, change91, change401} {
		ev.Outcome = workspace.AuditOK
		f.insert(t, ev)
	}
	if _, err := f.r.PruneAuditEvents(ctx, workspace.DefaultAuditRetention, now); err != nil {
		t.Fatal(err)
	}
	for ev, want := range map[*workspace.AuditEvent]bool{access91: false, access89: true, change91: true, change401: false} {
		if got := f.exists(t, ev.ID); got != want {
			t.Errorf("%s event from %s kept = %v, want %v", ev.Category, ev.OccurredAt.Format(time.DateOnly), got, want)
		}
	}
}

func TestAudit_RowCapTakesAccessEventsFirst(t *testing.T) {
	ctx := context.Background()
	f := newAuditFixture(t, "audit-cap")
	// Older than anything else in the table, so the cap reaches these first.
	base := time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC)
	var access, changes []*workspace.AuditEvent
	for i := range 3 {
		a := f.event(workspace.AuditAccess, base.Add(time.Duration(10+i)*time.Hour))
		c := f.event(workspace.AuditChange, base.Add(time.Duration(i)*time.Hour)) // older than every access event
		a.Outcome, c.Outcome = workspace.AuditOK, workspace.AuditOK
		f.insert(t, a)
		f.insert(t, c)
		access, changes = append(access, a), append(changes, c)
	}
	var total int64
	if err := f.db.QueryRow(`SELECT count(*) FROM audit_events`).Scan(&total); err != nil {
		t.Fatal(err)
	}
	if _, err := f.r.PruneAuditEvents(ctx, workspace.AuditRetention{MaxRows: total - 4}, time.Now()); err != nil {
		t.Fatal(err)
	}
	for _, a := range access {
		if f.exists(t, a.ID) {
			t.Error("an access event survived the cap while change events were older")
		}
	}
	if f.exists(t, changes[0].ID) {
		t.Error("the oldest change event survived the cap once the access events were gone")
	}
	if !f.exists(t, changes[1].ID) || !f.exists(t, changes[2].ID) {
		t.Error("the cap deleted more than it had to")
	}
}

// A rollback runs 000025's down migration, which must keep the trail; going
// up again finds the table, the rows and the trigger.
func TestAudit_DownThenUpKeepsRows(t *testing.T) {
	ctx := context.Background()
	f := newAuditFixture(t, "audit-down")
	ev := f.event(workspace.AuditChange, time.Now())
	ev.Outcome = workspace.AuditOK
	f.insert(t, ev)
	t.Cleanup(func() {
		if err := Migrate(f.db); err != nil {
			t.Errorf("migrate back up: %v", err)
		}
	})
	migrateTo(t, f.db, 24)
	if !f.exists(t, ev.ID) {
		t.Fatal("the down migration lost the trail")
	}
	if err := Migrate(f.db); err != nil {
		t.Fatalf("up again: %v", err)
	}
	if !f.exists(t, ev.ID) {
		t.Fatal("going up again lost the trail")
	}
	if _, err := f.db.ExecContext(ctx, `DELETE FROM audit_events WHERE id = $1`, ev.ID); err == nil {
		t.Fatal("the append-only trigger is gone after down and up")
	}
}

// Many writers at once: every Begin and Finish lands, none blocks another.
func TestAudit_ConcurrentWriters(t *testing.T) {
	ctx := context.Background()
	f := newAuditFixture(t, "audit-conc")
	a := &workspace.Auditor{Log: f.r}
	var wg sync.WaitGroup
	ids := make([]string, 40)
	for i := range ids {
		wg.Go(func() {
			ev := f.event(workspace.AuditChange, time.Time{})
			ev.ID = ""
			_, s, err := a.Begin(ctx, ev)
			if err != nil {
				t.Error(err)
				return
			}
			ids[i] = s.ID()
			s.Finish(ctx, workspace.AuditOK, "", func(c *workspace.AuditCompletion) { c.VersionAfter = fmt.Sprint(i) })
		})
	}
	wg.Wait()
	evs, err := f.r.ListAuditEvents(ctx, workspace.AuditQuery{CustomerSlug: f.slug, Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != len(ids) {
		t.Fatalf("%d events, want %d", len(evs), len(ids))
	}
	for _, ev := range evs {
		if ev.Outcome != workspace.AuditOK {
			t.Errorf("event %s is %s", ev.ID, ev.Outcome)
		}
	}
	for i := 1; i < len(evs); i++ {
		if evs[i-1].ID <= evs[i].ID {
			t.Fatal("events are not newest first by id")
		}
	}
}

// Hostile values a client controls: NUL bytes, invalid UTF-8 and control
// characters in the user agent and the correlation id never fail the write
// (Postgres refuses NUL in text and in JSON), and an address that is not one
// is simply not stored.
func TestAudit_HostileValuesAreStored(t *testing.T) {
	ctx := context.Background()
	f := newAuditFixture(t, "audit-hostile")
	a := &workspace.Auditor{Log: f.r}
	ev := f.event(workspace.AuditChange, time.Time{})
	ev.ID = ""
	ev.Actor.UserAgent = "curl\x00/8\xff\r\nX-Injected: 1" + strings.Repeat("a", 5000)
	ev.Actor.CorrelationID = "\x00\x01\x02change"
	ev.Actor.Label = "Jana\x00"
	ev.Actor.ClientIP = netip.Addr{}
	ev.ResourceName = "orders\x00"
	ev.Detail.Files = []workspace.AuditFile{{Repo: "rill", Path: "dash\x00boards/a.yaml"}}
	_, s, err := a.Begin(ctx, ev)
	if err != nil {
		t.Fatalf("a hostile header refused the change: %v", err)
	}
	s.Finish(ctx, workspace.AuditOK, "", nil)
	got, err := f.r.GetAuditEvent(ctx, f.slug, s.ID())
	if err != nil {
		t.Fatal(err)
	}
	if strings.ContainsAny(got.Actor.UserAgent, "\x00\r\n") || len(got.Actor.UserAgent) > 200 || got.Actor.ClientIP.IsValid() ||
		got.Actor.CorrelationID != "change" || got.Outcome != workspace.AuditOK {
		t.Fatalf("stored %+v", got.Actor)
	}
}

// A broken database refuses the change: Begin fails closed.
func TestAudit_BeginFailsClosed(t *testing.T) {
	ctx := context.Background()
	f := newAuditFixture(t, "audit-closed")
	db, err := sql.Open("pgx", "postgres://nobody:nothing@127.0.0.1:1/none?sslmode=disable&connect_timeout=1")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	a := &workspace.Auditor{Log: &Repository{DB: db}}
	ev := f.event(workspace.AuditChange, time.Time{})
	if _, _, err := a.Begin(ctx, ev); err != workspace.ErrAuditUnavailable {
		t.Fatalf("Begin = %v, want ErrAuditUnavailable", err)
	}
}

// The visibility clause, filters and the page cursor, as the read API uses
// them: what the in-memory log in the server tests assumes of this one.
func TestAudit_ListFiltersAndVisibility(t *testing.T) {
	f := newAuditFixture(t, "audit-list")
	ctx := context.Background()
	base := time.Now().Add(-time.Hour).UTC()
	mk := func(cat workspace.AuditCategory, actor, cred string, i int) *workspace.AuditEvent {
		ev := f.event(cat, base.Add(time.Duration(i)*time.Minute))
		ev.Actor.ID, ev.Actor.CredentialID = actor, cred
		f.insert(t, ev)
		return ev
	}
	change := mk(workspace.AuditChange, "alice", "", 0)
	cred := mk(workspace.AuditCredential, "bob", "", 1)
	access := mk(workspace.AuditAccess, "alice", "tok-a", 2)
	system := mk(workspace.AuditSystem, "git", "", 3)

	ids := func(q workspace.AuditQuery) []string {
		q.CustomerSlug = f.slug
		evs, err := f.r.ListAuditEvents(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, ev := range evs {
			out = append(out, ev.ID)
		}
		return out
	}
	if got := ids(workspace.AuditQuery{VisibleTo: &workspace.AuditVisibility{CredentialIDs: []string{"tok-a"}}}); fmt.Sprint(got) != fmt.Sprint([]string{system.ID, access.ID, change.ID}) {
		t.Errorf("visible to the token: %v", got)
	}
	if got := ids(workspace.AuditQuery{VisibleTo: &workspace.AuditVisibility{}}); len(got) != 2 {
		t.Errorf("visible to nobody in particular: %v", got)
	}
	if got := ids(workspace.AuditQuery{Before: access.ID, Limit: 1}); fmt.Sprint(got) != fmt.Sprint([]string{cred.ID}) {
		t.Errorf("page below the access event: %v", got)
	}
	if got := ids(workspace.AuditQuery{Categories: []workspace.AuditCategory{workspace.AuditSystem}}); fmt.Sprint(got) != fmt.Sprint([]string{system.ID}) {
		t.Errorf("by category: %v", got)
	}
	if got := ids(workspace.AuditQuery{ActorID: "alice", Since: base.Add(90 * time.Second)}); fmt.Sprint(got) != fmt.Sprint([]string{access.ID}) {
		t.Errorf("by actor since: %v", got)
	}
	if _, err := f.r.ListAuditEvents(ctx, workspace.AuditQuery{CustomerSlug: f.slug, Before: "not-a-uuid"}); !errors.Is(err, workspace.ErrInvalidPageToken) {
		t.Errorf("a bad cursor: %v", err)
	}
	if _, err := f.r.GetAuditEvent(ctx, f.slug, "not-a-uuid"); err != workspace.ErrAuditEventNotFound {
		t.Errorf("a bad id: %v", err)
	}
}
