package workspace

import (
	"context"
	"slices"
	"sort"
	"sync"
	"time"
)

// MemoryAuditLog is an in-process AuditLog for tests (in this module and in
// embedders') and throwaway local runs. It keeps the same rules as the
// postgres store where tests lean on them: only a pending row completes,
// ids order the list, visibility filters as the WHERE clause does. Err, when
// set, fails every write, as an unreachable database would.
type MemoryAuditLog struct {
	mu     sync.Mutex
	events []AuditEvent
	Err    error
}

var _ AuditLog = (*MemoryAuditLog)(nil)

// Events is a copy of every stored event, oldest first.
func (m *MemoryAuditLog) Events() []AuditEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.events)
}

// SetErr sets Err under the lock.
func (m *MemoryAuditLog) SetErr(err error) {
	m.mu.Lock()
	m.Err = err
	m.mu.Unlock()
}

func (m *MemoryAuditLog) InsertAuditEvent(_ context.Context, ev *AuditEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return m.Err
	}
	cp := *ev
	cp.Commits = slices.Clone(ev.Commits)
	m.events = append(m.events, cp)
	return nil
}

func (m *MemoryAuditLog) CompleteAuditEvent(_ context.Context, c AuditCompletion) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return m.Err
	}
	for i := range m.events {
		ev := &m.events[i]
		if ev.ID != c.ID || ev.Outcome != AuditPending {
			continue
		}
		ev.Outcome, ev.ErrorCode = c.Outcome, c.ErrorCode
		t := c.FinishedAt
		ev.FinishedAt = &t
		ev.ResourceName, ev.ResourceUID = c.ResourceName, c.ResourceUID
		ev.VersionBefore, ev.VersionAfter = c.VersionBefore, c.VersionAfter
		ev.Commits, ev.Detail = slices.Clone(c.Commits), c.Detail
		return nil
	}
	return ErrAuditEventNotFound
}

// memoryMatches is the postgres store's WHERE clause, for one event.
func memoryMatches(ev *AuditEvent, q AuditQuery) bool {
	switch {
	case ev.CustomerSlug != q.CustomerSlug,
		q.Before != "" && ev.ID >= q.Before,
		len(q.Categories) > 0 && !slices.Contains(q.Categories, ev.Category),
		!q.Since.IsZero() && ev.OccurredAt.Before(q.Since),
		!q.Until.IsZero() && !ev.OccurredAt.Before(q.Until):
		return false
	}
	return memoryFieldsMatch(ev, q) && memoryVisible(ev, q.VisibleTo)
}

// memoryFieldsMatch applies the query's equality filters.
func memoryFieldsMatch(ev *AuditEvent, q AuditQuery) bool {
	for _, f := range [][2]string{
		{q.ResourceKind, ev.ResourceKind},
		{q.ResourceName, ev.ResourceName},
		{q.ResourceUID, ev.ResourceUID},
		{q.ActorID, ev.Actor.ID},
		{q.CredentialID, ev.Actor.CredentialID},
	} {
		if f[0] != "" && f[0] != f[1] {
			return false
		}
	}
	return true
}

func memoryVisible(ev *AuditEvent, v *AuditVisibility) bool {
	if v == nil || ev.Category == AuditChange || ev.Category == AuditSystem {
		return true
	}
	return (ev.Actor.ID != "" && slices.Contains(v.ActorIDs, ev.Actor.ID)) ||
		(ev.Actor.CredentialID != "" && slices.Contains(v.CredentialIDs, ev.Actor.CredentialID))
}

func (m *MemoryAuditLog) ListAuditEvents(_ context.Context, q AuditQuery) ([]AuditEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []AuditEvent
	for _, ev := range m.events {
		if memoryMatches(&ev, q) {
			out = append(out, ev)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID > out[j].ID })
	limit := q.Limit
	if limit <= 0 || limit > 500 {
		limit = 500
	}
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *MemoryAuditLog) GetAuditEvent(_ context.Context, slug, id string) (*AuditEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ev := range m.events {
		if ev.ID == id && ev.CustomerSlug == slug {
			cp := ev
			return &cp, nil
		}
	}
	return nil, ErrAuditEventNotFound
}

func (m *MemoryAuditLog) KnownAuditCommits(_ context.Context, slug string, shas []string) (map[string]bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return nil, m.Err
	}
	out := map[string]bool{}
	for _, ev := range m.events {
		if ev.CustomerSlug != slug {
			continue
		}
		for _, c := range ev.Commits {
			if slices.Contains(shas, c) {
				out[c] = true
			}
		}
	}
	return out, nil
}

func (m *MemoryAuditLog) PruneAuditEvents(_ context.Context, r AuditRetention, now time.Time) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	kept := m.events[:0]
	for _, ev := range m.events {
		days := r.Days
		if ev.Category == AuditAccess {
			days = r.AccessDays
		}
		if days > 0 && ev.OccurredAt.Before(now.AddDate(0, 0, -days)) {
			n++
			continue
		}
		kept = append(kept, ev)
	}
	m.events = kept
	return n, nil
}

func (m *MemoryAuditLog) ExpirePendingAuditEvents(_ context.Context, olderThan time.Time) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	for i := range m.events {
		if m.events[i].Outcome == AuditPending && m.events[i].OccurredAt.Before(olderThan) {
			m.events[i].Outcome = AuditUnknown
			n++
		}
	}
	return n, nil
}
