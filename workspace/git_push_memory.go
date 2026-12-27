package workspace

import (
	"context"
	"slices"
	"sync"
	"time"
)

// MemoryGitPushStore is an in-process GitPushStore for tests (in this module
// and in embedders') and throwaway local runs. It keeps the postgres store's
// rules: a row already stored is kept (a signed delivery replaces a feed
// row of the same push), each ref's head is kept beside the rows, and a
// commit's pusher is its push to the default branch first, a signed
// delivery before a feed entry, one that names the account before one that
// does not, the earliest. Every push is an event, read like the
// database's (git_push_events: by range, a superseded feed event left out).
// Err, when set, fails every call.
type MemoryGitPushStore struct {
	mu       sync.Mutex
	rows     []GitPush
	events   []memoryPushEvent
	heads    map[string]GitPushHead
	webhooks map[string]GitPushWebhook
	Err      error
}

var _ GitPushStore = (*MemoryGitPushStore)(nil)

// memoryPushEvent is a stored event; superseded, a feed event a late
// signed delivery stands for.
type memoryPushEvent struct {
	GitPushEvent
	superseded bool
}

// Events is a copy of every stored event that is read (not superseded),
// oldest first.
func (m *MemoryGitPushStore) Events() []GitPushEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []GitPushEvent
	for _, e := range m.events {
		if !e.superseded {
			out = append(out, e.GitPushEvent)
		}
	}
	return out
}

// Rows is a copy of every stored row, oldest first.
func (m *MemoryGitPushStore) Rows() []GitPush {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.rows)
}

func (m *MemoryGitPushStore) GitPushHead(_ context.Context, _, repo, ref string) (GitPushHead, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return GitPushHead{}, false, m.Err
	}
	h, ok := m.heads[repo+"\x00"+ref]
	return h, ok, nil
}

func (m *MemoryGitPushStore) KnownGitPushCommits(_ context.Context, _, repo string, shas []string) (map[string]bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return nil, m.Err
	}
	known := map[string]bool{}
	for _, r := range m.rows {
		if r.Repo == repo && r.SHA != "" && slices.Contains(shas, r.SHA) {
			known[r.SHA] = true
		}
	}
	return known, nil
}

func (m *MemoryGitPushStore) RecordGitPushes(_ context.Context, _ string, rows []GitPush, events []GitPushEvent, head GitPushHead) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return m.Err
	}
	for _, row := range rows {
		if i := m.indexLocked(row); i < 0 {
			m.rows = append(m.rows, row)
		} else {
			m.upgradeLocked(i, row)
		}
	}
	for _, ev := range events {
		m.events = append(m.events, memoryPushEvent{GitPushEvent: ev})
	}
	if head.Ref != "" {
		if m.heads == nil {
			m.heads = map[string]GitPushHead{}
		}
		m.heads[head.Repo+"\x00"+head.Ref] = head
	}
	return nil
}

func (m *MemoryGitPushStore) UpgradeGitPushes(_ context.Context, _ string, rows []GitPush, event GitPushEvent) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return m.Err
	}
	for _, row := range rows {
		if i := m.indexLocked(row); i >= 0 && samePusher(m.rows[i].PusherID, row.PusherID) {
			m.upgradeLocked(i, row)
		}
	}
	m.upgradeEventLocked(event)
	return nil
}

// upgradeEventLocked adds a late signed delivery's event, as the database
// does.
func (m *MemoryGitPushStore) upgradeEventLocked(event GitPushEvent) {
	if event.Source != GitPushFromWebhook {
		return
	}
	feed, replay := m.openFeedLocked(event)
	stored := slices.ContainsFunc(m.rows, func(r GitPush) bool {
		return r.Repo == event.Repo && r.Ref == event.Ref && r.Before == event.Before && r.After == event.After
	})
	if replay || (feed < 0 && !stored) {
		return // a replay, or one after the prune
	}
	if feed >= 0 {
		m.events[feed].superseded = true
	}
	m.events = append(m.events, memoryPushEvent{GitPushEvent: event})
}

// openFeedLocked is the newest read feed event of event's range that names
// no account or event's (-1 when none), and whether event's account has a
// read signed event of the range already (a replay).
func (m *MemoryGitPushStore) openFeedLocked(event GitPushEvent) (feed int, replay bool) {
	feed = -1
	for i, e := range m.events {
		if e.superseded || !sameRange(e.GitPushEvent, event) {
			continue
		}
		switch {
		case e.Source == GitPushFromWebhook && e.PusherID == event.PusherID:
			replay = true
		case e.Source == GitPushFromFeed && samePusher(e.PusherID, event.PusherID):
			feed = i
		}
	}
	return feed, replay
}

// samePusher: a stored record that names no account (0), or the same one.
func samePusher(stored, signed int64) bool {
	return stored == 0 || stored == signed
}

// sameRange: both are pushes of one range of one ref.
func sameRange(a, b GitPushEvent) bool {
	return a.Repo == b.Repo && a.Ref == b.Ref && a.Before == b.Before && a.After == b.After
}

// Prune deletes the events received before t, and the rows received before
// it that no remaining event of their range needs, as the retention sweep
// does; the heads stay.
func (m *MemoryGitPushStore) Prune(t time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = slices.DeleteFunc(m.events, func(e memoryPushEvent) bool { return e.ReceivedAt.Before(t) })
	// A row an event of its range still needs (a later repeat) stays.
	m.rows = slices.DeleteFunc(m.rows, func(r GitPush) bool {
		return r.ReceivedAt.Before(t) && !slices.ContainsFunc(m.events, func(e memoryPushEvent) bool {
			return e.Repo == r.Repo && e.Ref == r.Ref && e.Before == r.Before && e.After == r.After
		})
	})
}

// indexLocked is the stored row of row's push and commit, -1 when none.
func (m *MemoryGitPushStore) indexLocked(row GitPush) int {
	return slices.IndexFunc(m.rows, func(r GitPush) bool {
		return r.Repo == row.Repo && r.Ref == row.Ref && r.Before == row.Before && r.After == row.After && r.SHA == row.SHA
	})
}

// upgradeLocked lets a signed row replace the feed's row i, as the
// database's trigger allows: who pushed, nothing else.
func (m *MemoryGitPushStore) upgradeLocked(i int, row GitPush) {
	if m.rows[i].Source == GitPushFromFeed && row.Source == GitPushFromWebhook {
		m.rows[i].PusherID, m.rows[i].PusherLogin, m.rows[i].Source, m.rows[i].Delivery = row.PusherID, row.PusherLogin, row.Source, row.Delivery
	}
}

func (m *MemoryGitPushStore) GitPushers(_ context.Context, _ string, commits []GitCommitRef) (map[GitCommitRef]GitPusher, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return nil, m.Err
	}
	out := map[GitCommitRef]GitPusher{}
	best := map[GitCommitRef]int{}
	for _, r := range m.rows {
		ref := GitCommitRef{Repo: r.Repo, SHA: r.SHA}
		if r.SHA == "" || !slices.Contains(commits, ref) {
			continue
		}
		if b, ok := best[ref]; !ok || pusherRank(r) < b {
			best[ref] = pusherRank(r)
			out[ref] = GitPusher{Login: r.PusherLogin, Source: r.Source, Final: r.DefaultBranch && r.Source == GitPushFromWebhook}
		}
	}
	for ref, p := range out {
		p.Pushes, p.PushesTruncated = m.pushesLocked(ref)
		out[ref] = p
	}
	return out, nil
}

// pushesLocked are the events whose range has a row of ref's commit, oldest
// first, at most GitPushesListed (the newest).
func (m *MemoryGitPushStore) pushesLocked(ref GitCommitRef) ([]GitPushRecord, bool) {
	var all []GitPushRecord
	for _, e := range m.events {
		if e.superseded || e.Repo != ref.Repo {
			continue
		}
		if slices.ContainsFunc(m.rows, func(r GitPush) bool {
			return r.Repo == e.Repo && r.SHA == ref.SHA && r.Ref == e.Ref && r.Before == e.Before && r.After == e.After
		}) {
			all = append(all, GitPushRecord{Login: e.PusherLogin, Source: e.Source, Ref: e.Ref, ReceivedAt: e.ReceivedAt})
		}
	}
	// Stored in the order received; a stable sort keeps it among equals.
	slices.SortStableFunc(all, func(a, b GitPushRecord) int { return a.ReceivedAt.Compare(b.ReceivedAt) })
	if len(all) > GitPushesListed {
		return all[len(all)-GitPushesListed:], true
	}
	return all, false
}

func (m *MemoryGitPushStore) GetGitPushWebhook(_ context.Context, _, repo string) (*GitPushWebhook, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return nil, m.Err
	}
	w, ok := m.webhooks[repo]
	if !ok {
		return nil, nil
	}
	return &w, nil
}

func (m *MemoryGitPushStore) SetGitPushWebhook(_ context.Context, _ string, w GitPushWebhook) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return m.Err
	}
	if m.webhooks == nil {
		m.webhooks = map[string]GitPushWebhook{}
	}
	m.webhooks[w.Repo] = w
	return nil
}

// pusherRank orders a commit's rows as GitPushers prefers them, lowest first.
func pusherRank(r GitPush) int {
	n := 0
	if !r.DefaultBranch {
		n += 4
	}
	if r.Source != GitPushFromWebhook {
		n += 2
	}
	if r.PusherLogin == "" {
		n++
	}
	return n
}
