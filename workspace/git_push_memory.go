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
// does not, the earliest. Err, when set,
// fails every call.
type MemoryGitPushStore struct {
	mu       sync.Mutex
	rows     []GitPush
	heads    map[string]GitPushHead
	webhooks map[string]GitPushWebhook
	Err      error
}

var _ GitPushStore = (*MemoryGitPushStore)(nil)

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

func (m *MemoryGitPushStore) RecordGitPushes(_ context.Context, _ string, rows []GitPush, head GitPushHead) error {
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
	if head.Ref != "" {
		if m.heads == nil {
			m.heads = map[string]GitPushHead{}
		}
		m.heads[head.Repo+"\x00"+head.Ref] = head
	}
	return nil
}

func (m *MemoryGitPushStore) UpgradeGitPushes(_ context.Context, _ string, rows []GitPush) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return m.Err
	}
	for _, row := range rows {
		if i := m.indexLocked(row); i >= 0 {
			m.upgradeLocked(i, row)
		}
	}
	return nil
}

// Prune deletes the rows received before t, as the retention sweep does;
// the heads stay.
func (m *MemoryGitPushStore) Prune(t time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rows = slices.DeleteFunc(m.rows, func(r GitPush) bool { return r.ReceivedAt.Before(t) })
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
	return out, nil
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
