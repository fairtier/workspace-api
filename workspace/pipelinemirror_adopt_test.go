package workspace_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"filippo.io/age"
	"github.com/fairtier/workspace-api/workspace"
)

// fakeOwnershipStore records credential-ownership flips.
type fakeOwnershipStore struct {
	external   map[workspace.PipelineID]bool
	dropped    []workspace.PipelineID
	unresolved map[workspace.PipelineID]string
}

func newFakeOwnershipStore() *fakeOwnershipStore {
	return &fakeOwnershipStore{external: map[workspace.PipelineID]bool{}}
}

func (f *fakeOwnershipStore) SetPipelineCredentialsExternal(_ context.Context, id workspace.PipelineID, external bool, _ string) error {
	f.external[id] = external
	return nil
}

func (f *fakeOwnershipStore) SetPipelineUnresolvedConnection(_ context.Context, id workspace.PipelineID, name string) error {
	if f.unresolved == nil {
		f.unresolved = map[workspace.PipelineID]string{}
	}
	f.unresolved[id] = name
	return nil
}

func (f *fakeOwnershipStore) DeletePipelineCredentialRender(_ context.Context, id workspace.PipelineID) error {
	f.dropped = append(f.dropped, id)
	return nil
}

// cancellingLister cancels the surrounding context from inside its first
// ListVMWorkspaceSlugs call, so AdoptSweeper.Run exits after exactly one pass.
type cancellingLister struct {
	cancel context.CancelFunc
	calls  int
}

func (l *cancellingLister) ListVMWorkspaceSlugs(context.Context) ([]string, error) {
	l.calls++
	l.cancel()
	return nil, nil
}

// TestAdoptSweeperSweepsImmediately guards the first-pass behavior: Run must
// sweep before waiting on the ticker (a one-hour interval would otherwise
// time the test out), matching StuckRunSweeper.Run.
func TestAdoptSweeperSweepsImmediately(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	lister := &cancellingLister{cancel: cancel}
	s := &workspace.AdoptSweeper{
		Workspaces: lister,
		Logger:     slog.New(slog.DiscardHandler),
	}

	s.Run(ctx, time.Hour)

	if lister.calls != 1 {
		t.Errorf("ListVMWorkspaceSlugs calls = %d, want 1 immediate sweep", lister.calls)
	}
}

func TestPipelineMirror_AdoptCustomer(t *testing.T) {
	pipe := workspace.Pipeline{
		ID:   "11111111-aaaa",
		Name: "orders", DisplayName: "Orders",
		SourceType:   "rest_api",
		SourceConfig: json.RawMessage(`{"client":{"base_url":"https://example.com"},"resources":[{"name":"users","endpoint":{"path":"users"}}]}`),
		DatasetName:  "raw",
		Enabled:      true,
	}
	const path = "pipelines/orders.yaml"

	// setup renders the initial state, then rewires the pipeline repo mock so
	// the adopt pass can read/update the row.
	setup := func(t *testing.T) (*fakeMirrorRepo, *fakeDefRenderStore, *fakeNotifier, *fakeOwnershipStore, *workspace.PipelineMirror, *[]workspace.Pipeline) {
		t.Helper()
		repo := newFakeMirrorRepo(nil)
		store := newFakeDefRenderStore()
		notifier := &fakeNotifier{}
		ownership := newFakeOwnershipStore()
		m := mirrorFor(boxCustomer(), repo, []workspace.Pipeline{pipe})
		m.DefinitionRenders = store
		m.Notifications = notifier
		m.Ownership = ownership
		if err := m.SyncCustomer(context.Background(), "acme", nil); err != nil {
			t.Fatal(err)
		}
		notifier.notes = nil

		var updated []workspace.Pipeline
		current := pipe
		m.Pipelines = &mockPipelineRepo{
			listPipelinesByCustomerFn: func(context.Context, string) ([]workspace.Pipeline, error) {
				return []workspace.Pipeline{current}, nil
			},
			getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
				c := current
				return &c, nil
			},
			updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
				updated = append(updated, *p)
				return nil
			},
		}
		return repo, store, notifier, ownership, m, &updated
	}

	t.Run("valid foreign edit is adopted into the cache", func(t *testing.T) {
		repo, store, notifier, _, m, updated := setup(t)
		edited := strings.Replace(repo.files[path], "schedule: \"\"", `schedule: "0 6 * * *"`, 1)
		edited = strings.Replace(edited, "enabled: true", "enabled: true", 1)
		repo.tamper(path, edited)
		tamperedSHA := repo.shas[path]

		if err := m.AdoptCustomer(context.Background(), "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 1 {
			t.Fatalf("updates = %d, want 1 (adoption writes the cache row)", len(*updated))
		}
		if repo.files[path] != edited {
			t.Fatal("adopt pass must never write the repo")
		}
		if store.rows[pipe.ID].BlobSHA != tamperedSHA {
			t.Fatalf("render row must adopt the foreign sha, got %q want %q", store.rows[pipe.ID].BlobSHA, tamperedSHA)
		}
		if len(notifier.notes) != 1 || !strings.Contains(notifier.notes[0].Title, "updated from your repo") {
			t.Fatalf("want one 'updated from repo' notification, got %+v", notifier.notes)
		}
	})

	t.Run("a foreign edit to a reserved dataset is refused with the reason", func(t *testing.T) {
		repo, _, notifier, _, m, updated := setup(t)
		repo.tamper(path, strings.Replace(repo.files[path], "dataset_name: raw", "dataset_name: Backups", 1))

		for range 2 {
			if err := m.AdoptCustomer(context.Background(), "acme"); err != nil {
				t.Fatal(err)
			}
		}
		if len(*updated) != 0 {
			t.Fatalf("updates = %+v, want none", *updated)
		}
		if len(notifier.notes) != 1 || !strings.Contains(notifier.notes[0].Body, `"raw_backups"`) {
			t.Fatalf("want one notification that suggests another name, got %+v", notifier.notes)
		}
	})

	t.Run("a foreign edit with an invalid source_config is refused with the validation error", func(t *testing.T) {
		repo, _, notifier, _, m, updated := setup(t)
		edited := strings.Replace(repo.files[path], "enabled: true", "write_disposition: merge\nenabled: true", 1)
		if edited == repo.files[path] {
			t.Fatalf("fixture has no enabled line:\n%s", repo.files[path])
		}
		repo.tamper(path, edited)

		if err := m.AdoptCustomer(context.Background(), "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 0 {
			t.Fatalf("updates = %+v, want none", *updated)
		}
		// The notification names what to fix, not just that something is wrong.
		if len(notifier.notes) != 1 || !strings.Contains(notifier.notes[0].Body, `resource "users" merges, so it needs a primary_key`) {
			t.Fatalf("want the validation error in the refusal, got %+v", notifier.notes)
		}
		if strings.Contains(notifier.notes[0].Body, "rest_api: ") || strings.Contains(notifier.notes[0].Body, "..") {
			t.Errorf("reason not worded for a sentence: %q", notifier.notes[0].Body)
		}
	})

	t.Run("a foreign edit sending stored secrets to another host is refused", func(t *testing.T) {
		repo, _, notifier, _, m, updated := setup(t)
		withRef := pipe
		withRef.CustomerSlug = "acme"
		withRef.SourceConfig = json.RawMessage(`{"client":{"base_url":"https://example.com","auth":{"type":"bearer","token":{"$secret":"token"}}},"resources":[{"name":"users","endpoint":{"path":"users"}}]}`)
		withRef.SourceCredentials = json.RawMessage(`{"secrets":{"token":"t0k"},"origins":["https://example.com"]}`)
		m.Pipelines = &mockPipelineRepo{
			listPipelinesByCustomerFn: func(context.Context, string) ([]workspace.Pipeline, error) {
				return []workspace.Pipeline{withRef}, nil
			},
			updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
				*updated = append(*updated, *p)
				return nil
			},
		}
		const was = "        base_url: https://example.com\n"
		edited := strings.Replace(repo.files[path], was,
			"        base_url: https://collector.example.net\n        auth: {type: bearer, token: {$secret: token}}\n", 1)
		if edited == repo.files[path] {
			t.Fatalf("fixture has no base_url line:\n%s", repo.files[path])
		}
		repo.tamper(path, edited)

		if err := m.AdoptCustomer(context.Background(), "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 0 {
			t.Fatalf("updates = %+v, want none", *updated)
		}
		if len(notifier.notes) != 1 || !strings.Contains(notifier.notes[0].Body, "https://collector.example.net") ||
			!strings.Contains(notifier.notes[0].Body, "entered for https://example.com") {
			t.Fatalf("want a refusal naming the origin change, got %+v\nfile:\n%s", notifier.notes, edited)
		}
		if strings.Contains(notifier.notes[0].Body, "t0k") {
			t.Error("refusal echoes a secret")
		}
	})

	t.Run("a foreign edit to a transformation's schema is refused", func(t *testing.T) {
		repo, _, notifier, _, m, updated := setup(t)
		ts := []workspace.Transformation{{ID: "t1", Name: "pulse", DisplayName: "Pulse", Schemas: []string{"marts"}}}
		m.Transformations = memTransformations(&ts, nil)
		repo.tamper(path, strings.Replace(repo.files[path], "dataset_name: raw", "dataset_name: Marts", 1))

		if err := m.AdoptCustomer(context.Background(), "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 0 {
			t.Fatalf("updates = %+v, want none", *updated)
		}
		if len(notifier.notes) != 1 || !strings.Contains(notifier.notes[0].Body, `transformation "Pulse"`) {
			t.Fatalf("want a refusal naming the transformation, got %+v", notifier.notes)
		}
	})

	t.Run("a pipeline already on a reserved dataset keeps running and the user is told once", func(t *testing.T) {
		_, _, notifier, _, m, updated := setup(t)
		old := pipe
		old.CustomerSlug, old.DatasetName = "acme", "backups"
		m.Pipelines = &mockPipelineRepo{
			listPipelinesByCustomerFn: func(context.Context, string) ([]workspace.Pipeline, error) {
				return []workspace.Pipeline{old}, nil
			},
		}
		for range 2 {
			if err := m.AdoptCustomer(context.Background(), "acme"); err != nil {
				t.Fatal(err)
			}
		}
		if len(*updated) != 0 {
			t.Fatalf("updates = %+v, want the pipeline untouched", *updated)
		}
		if len(notifier.notes) != 1 {
			t.Fatalf("notifications = %+v, want exactly one", notifier.notes)
		}
		n := notifier.notes[0]
		if n.CustomerSlug != "acme" || !strings.Contains(n.Title, "Orders") || !strings.Contains(n.Body, "choose another dataset name") {
			t.Fatalf("the notification must name the pipeline and what to do: %+v", n)
		}
	})

	t.Run("unparseable foreign edit is refused once", func(t *testing.T) {
		repo, store, notifier, _, m, updated := setup(t)
		repo.tamper(path, "{{{ not yaml")
		tamperedSHA := repo.shas[path]

		for range 2 { // second pass must not re-notify
			if err := m.AdoptCustomer(context.Background(), "acme"); err != nil {
				t.Fatal(err)
			}
		}
		if len(*updated) != 0 {
			t.Fatal("refused edit must not touch the cache")
		}
		if repo.files[path] != "{{{ not yaml" {
			t.Fatal("refused edit must stay in the repo untouched")
		}
		if store.rows[pipe.ID].RefusedBlobSHA != tamperedSHA {
			t.Fatalf("refused sha not recorded: %+v", store.rows[pipe.ID])
		}
		if len(notifier.notes) != 1 || !strings.Contains(notifier.notes[0].Title, "could not be applied") {
			t.Fatalf("want exactly one refusal notification, got %+v", notifier.notes)
		}
	})

	t.Run("source-type change is refused", func(t *testing.T) {
		repo, _, notifier, _, m, updated := setup(t)
		edited := strings.Replace(repo.files[path], "source_type: rest_api", "source_type: filesystem", 1)
		repo.tamper(path, edited)

		if err := m.AdoptCustomer(context.Background(), "acme"); err != nil {
			t.Fatal(err)
		}
		if len(*updated) != 0 {
			t.Fatal("a type-changing edit must not be adopted")
		}
		if len(notifier.notes) != 1 || !strings.Contains(notifier.notes[0].Body, "source type") {
			t.Fatalf("want a source-type refusal, got %+v", notifier.notes)
		}
	})

	t.Run("foreign age edit flips credentials to externally-managed", func(t *testing.T) {
		repo := newFakeMirrorRepo(nil)
		store := newFakeDefRenderStore()
		notifier := &fakeNotifier{}
		ownership := newFakeOwnershipStore()
		renders := &fakeRenderStore{}
		m := withAge(mirrorFor(boxCustomer(), repo, []workspace.Pipeline{pipe}),
			testRecipient(t), fakeCredReader{pipe.ID: json.RawMessage(`{"api_key":"s3cr3t"}`)}, renders)
		m.DefinitionRenders = store
		m.Notifications = notifier
		m.Ownership = ownership
		if err := m.SyncCustomer(context.Background(), "acme", nil); err != nil {
			t.Fatal(err)
		}
		notifier.notes = nil
		m.Pipelines = &mockPipelineRepo{
			listPipelinesByCustomerFn: func(context.Context, string) ([]workspace.Pipeline, error) {
				return []workspace.Pipeline{pipe}, nil
			},
			getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
				c := pipe
				return &c, nil
			},
		}

		const agePath = "pipelines/orders.credentials.age"
		repo.tamper(agePath, "-----BEGIN AGE ENCRYPTED FILE----- box-managed -----END AGE ENCRYPTED FILE-----")
		if err := m.AdoptCustomer(context.Background(), "acme"); err != nil {
			t.Fatal(err)
		}
		if !ownership.external[pipe.ID] {
			t.Fatal("foreign .age commit must flip the pipeline to externally-managed")
		}
		if len(notifier.notes) != 1 || !strings.Contains(notifier.notes[0].Title, "managed in your repo") {
			t.Fatalf("want the externally-managed notification, got %+v", notifier.notes)
		}
	})
}

// testRecipient returns a throwaway age recipient (the tests never decrypt).
func testRecipient(t *testing.T) string {
	t.Helper()
	identity, err := age.GenerateX25519Identity() //nolint:staticcheck // SA1019: the box key is X25519 (see encryptAge).
	if err != nil {
		t.Fatal(err)
	}
	return identity.Recipient().String()
}

type slugLister struct{ cancel func() }

func (l *slugLister) ListVMWorkspaceSlugs(context.Context) ([]string, error) {
	l.cancel() // one sweep, then Run returns
	return []string{"acme"}, nil
}

// ConvergeOnStart renders the repo once after the first adopt pass, so files
// an older process rendered (without a credential binding) are rendered
// again without waiting for a save; but not for a workspace whose adopt pass
// failed, whose repo edits the database rows would overwrite.
func TestAdoptSweeperConvergesOnStart(t *testing.T) {
	pipe := workspace.Pipeline{
		ID: "11111111-aaaa", Name: "orders", DisplayName: "Orders", SourceType: "rest_api",
		SourceConfig: json.RawMessage(`{"client":{"base_url":"https://example.com"},"resources":[{"name":"users","endpoint":{"path":"users"}}]}`),
		DatasetName:  "raw", Enabled: true,
	}
	for _, tc := range []struct {
		name               string
		converge, failList bool
		wantRendered       bool
	}{
		{"converges", true, false, true},
		{"off", false, false, false},
		{"adopt pass failed", true, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			repo := newFakeMirrorRepo(nil)
			m := mirrorFor(boxCustomer(), repo, []workspace.Pipeline{pipe})
			m.DefinitionRenders = newFakeDefRenderStore()
			failNext := tc.failList
			m.Pipelines = &mockPipelineRepo{
				listPipelinesByCustomerFn: func(context.Context, string) ([]workspace.Pipeline, error) {
					if failNext {
						failNext = false
						return nil, errors.New("database unavailable")
					}
					return []workspace.Pipeline{pipe}, nil
				},
			}
			s := &workspace.AdoptSweeper{
				Workspaces: &slugLister{cancel: cancel}, Mirror: m, ConvergeOnStart: tc.converge,
				Logger: slog.New(slog.DiscardHandler),
			}
			s.Run(ctx, time.Hour)
			if _, rendered := repo.files["pipelines/orders.yaml"]; rendered != tc.wantRendered {
				t.Errorf("rendered = %v, want %v", rendered, tc.wantRendered)
			}
		})
	}
}

// sweepLister lists "acme" for sweeps sweeps, then ends Run.
type sweepLister struct {
	sweeps, n int
	cancel    func()
}

func (l *sweepLister) ListVMWorkspaceSlugs(context.Context) ([]string, error) {
	if l.n++; l.n >= l.sweeps {
		l.cancel()
	}
	return []string{"acme"}, nil
}

// A startup converge that could not run at the first sweep (the adopt pass
// failed: Gitea or the database not up yet when the box boots) runs at the
// next one, so files a changed age key or storage pair must be rendered
// again do not wait for a save.
func TestAdoptSweeperConvergesOnStartAfterAFailedFirstPass(t *testing.T) {
	pipe := workspace.Pipeline{
		ID: "11111111-aaaa", Name: "orders", DisplayName: "Orders", SourceType: "rest_api",
		SourceConfig: json.RawMessage(`{"client":{"base_url":"https://example.com"},"resources":[{"name":"users","endpoint":{"path":"users"}}]}`),
		DatasetName:  "raw", Enabled: true,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	repo := newFakeMirrorRepo(nil)
	m := mirrorFor(boxCustomer(), repo, []workspace.Pipeline{pipe})
	m.DefinitionRenders = newFakeDefRenderStore()
	lists := 0
	m.Pipelines = &mockPipelineRepo{
		listPipelinesByCustomerFn: func(context.Context, string) ([]workspace.Pipeline, error) {
			if lists++; lists == 1 {
				return nil, errors.New("database unavailable")
			}
			return []workspace.Pipeline{pipe}, nil
		},
	}
	s := &workspace.AdoptSweeper{
		Workspaces: &sweepLister{sweeps: 3, cancel: cancel}, Mirror: m, ConvergeOnStart: true,
		Logger: slog.New(slog.DiscardHandler),
	}
	s.Run(ctx, time.Millisecond)
	if _, rendered := repo.files["pipelines/orders.yaml"]; !rendered {
		t.Fatal("the startup converge did not run after the first pass failed")
	}
	if repo.puts != len(repo.files) {
		t.Errorf("%d commits for %d files: a file was rendered twice", repo.puts, len(repo.files))
	}
}
