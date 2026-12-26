package workspace_test

import (
	"context"
	"errors"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

// memMirrorStore is PushMirrorStore in memory, checking pre as the database
// does.
type memMirrorStore struct {
	recs map[string]workspace.PushMirrorRecord
	next int64
}

func (m *memMirrorStore) GetPushMirrorRecord(_ context.Context, _, repo string) (*workspace.PushMirrorRecord, error) {
	r, ok := m.recs[repo]
	if !ok {
		return nil, nil
	}
	return &r, nil
}

func (m *memMirrorStore) SetPushMirrorRecord(_ context.Context, _, repo string, rec workspace.PushMirrorRecord, pre workspace.Precondition) (int64, error) {
	if err := pre.Check("push_mirror", m.recs[repo].Version); err != nil {
		return 0, err
	}
	m.next++
	rec.Version = m.next
	m.recs[repo] = rec
	return rec.Version, nil
}

func (m *memMirrorStore) DeletePushMirrorRecord(_ context.Context, _, repo string, pre workspace.Precondition) error {
	if err := pre.Check("push_mirror", m.recs[repo].Version); err != nil {
		return err
	}
	delete(m.recs, repo)
	return nil
}

// failingAddMirror refuses every new mirror.
type failingAddMirror struct{ *fakeMirrorClient }

func (failingAddMirror) AddPushMirror(context.Context, string, string, string, string, string) error {
	return errors.New("gitea refused")
}

func TestPushMirror_Versions(t *testing.T) {
	ctx := context.Background()
	client := &fakeMirrorClient{}
	store := &memMirrorStore{recs: map[string]workspace.PushMirrorRecord{}, next: 100}
	svc := mirrorService(boxCustomer(), client)
	svc.Mirrors, svc.Fingerprints = store, keyedFingerprints()

	m, err := svc.SetPushMirror(ctx, "u1", "rill", "https://github.com/acme/a.git", "acme", "tok1", workspace.IfVersion(0))
	if err != nil || m.Version == 0 || m.RemoteUsername != "acme" || m.PasswordFingerprint == "" {
		t.Fatalf("set = %+v, %v", m, err)
	}
	got, ok, err := svc.GetPushMirror(ctx, "u1", "rill")
	if err != nil || !ok || got.Version != m.Version || got.RemoteUsername != "acme" || got.PasswordFingerprint != m.PasswordFingerprint {
		t.Fatalf("get = %+v, %v, %v", got, ok, err)
	}

	var conflict *workspace.ErrVersionConflict
	if _, err := svc.SetPushMirror(ctx, "u1", "rill", "https://github.com/acme/b.git", "acme", "tok2", workspace.IfVersion(0)); !errors.As(err, &conflict) || conflict.Current != m.Version {
		t.Fatalf("stale set: err = %v", err)
	}
	m2, err := svc.SetPushMirror(ctx, "u1", "rill", "https://github.com/acme/a.git", "acme", "tok2", workspace.IfVersion(m.Version))
	if err != nil || m2.Version == m.Version || m2.PasswordFingerprint == m.PasswordFingerprint {
		t.Fatalf("rotation = %+v, %v; want a new version and fingerprint", m2, err)
	}

	// A mirror someone replaced in Gitea directly is not the record's.
	client.mirrors = []workspace.PushMirror{{RemoteName: "x", RemoteURL: "https://gitlab.com/other/c.git"}}
	got, _, _ = svc.GetPushMirror(ctx, "u1", "rill")
	if got.Version != 0 || got.RemoteUsername != "" || got.PasswordFingerprint != "" {
		t.Fatalf("foreign mirror read as ours: %+v", got)
	}

	// Gitea refusing the mirror puts the record back.
	client.mirrors = []workspace.PushMirror{{RemoteName: "m", RemoteURL: "https://github.com/acme/a.git"}}
	svc.NewMirrorClient = func(string, string, string) workspace.RepoMirrorClient { return failingAddMirror{client} }
	if _, err := svc.SetPushMirror(ctx, "u1", "rill", "https://github.com/acme/d.git", "bob", "tok3", workspace.IfVersion(m2.Version)); err == nil {
		t.Fatal("a mirror Gitea refused was set")
	}
	if rec := store.recs["rill"]; rec.RemoteURL != "https://github.com/acme/a.git" || rec.RemoteUsername != "acme" {
		t.Fatalf("record after a refused set = %+v", rec)
	}

	svc.NewMirrorClient = func(string, string, string) workspace.RepoMirrorClient { return client }
	client.mirrors = []workspace.PushMirror{{RemoteName: "m", RemoteURL: "https://github.com/acme/a.git"}}
	cur, _, _ := svc.GetPushMirror(ctx, "u1", "rill")
	if err := svc.DeletePushMirror(ctx, "u1", "rill", workspace.IfVersion(cur.Version+1)); !errors.As(err, &conflict) {
		t.Fatalf("stale delete: err = %v", err)
	}
	if err := svc.DeletePushMirror(ctx, "u1", "rill", workspace.IfVersion(cur.Version)); err != nil {
		t.Fatal(err)
	}
	if _, ok := store.recs["rill"]; ok || len(client.mirrors) != 0 {
		t.Fatalf("after delete: record %v, mirrors %v", store.recs, client.mirrors)
	}
	if err := svc.DeletePushMirror(ctx, "u1", "rill", workspace.IfVersion(0)); err != nil {
		t.Errorf("delete of none, expecting none: %v", err)
	}
}
