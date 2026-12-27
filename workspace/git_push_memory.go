package workspace

import (
	"context"
	"slices"
	"sync"
)

// MemoryGitPushStore is an in-process GitPushStore for tests (in this module
// and in embedders') and throwaway local runs. It keeps the postgres store's
// rules: a row already stored is kept (a signed delivery replaces a feed
// row of the same push), the newest row of a ref is its last, and a
// commit's pusher is its push to the default branch first, a signed
// delivery before a feed entry, one that names the account before one that
// does not, the earliest. Err, when set,
// fails every call.
type MemoryGitPushStore struct {
	mu       sync.Mutex
	rows     []GitPush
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

func (m *MemoryGitPushStore) LastGitPushAfter(_ context.Context, _, repo, ref string) (string, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return "", false, m.Err
	}
	for i := len(m.rows) - 1; i >= 0; i-- {
		if r := m.rows[i]; r.Repo == repo && r.Ref == ref {
			return r.After, true, nil
		}
	}
	return "", false, nil
}

func (m *MemoryGitPushStore) HasGitPush(_ context.Context, _, repo, ref, before, after string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return false, m.Err
	}
	return slices.ContainsFunc(m.rows, func(r GitPush) bool {
		return r.Repo == repo && r.Ref == ref && r.Before == before && r.After == after && r.Source == GitPushFromWebhook
	}), nil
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

func (m *MemoryGitPushStore) RecordGitPushes(_ context.Context, _ string, rows []GitPush) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.Err != nil {
		return m.Err
	}
	for _, row := range rows {
		i := slices.IndexFunc(m.rows, func(r GitPush) bool {
			return r.Repo == row.Repo && r.Ref == row.Ref && r.Before == row.Before && r.After == row.After && r.SHA == row.SHA
		})
		switch {
		case i < 0:
			m.rows = append(m.rows, row)
		case m.rows[i].Source == GitPushFromFeed && row.Source == GitPushFromWebhook:
			m.rows[i].PusherID, m.rows[i].PusherLogin, m.rows[i].Source, m.rows[i].Delivery = row.PusherID, row.PusherLogin, row.Source, row.Delivery
		}
	}
	return nil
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
