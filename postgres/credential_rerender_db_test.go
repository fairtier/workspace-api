package postgres

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"filippo.io/age"
	"filippo.io/age/armor"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/crypto"
	"github.com/fairtier/workspace-api/workspace"
)

// A box's age key and storage credentials reach workspace-api as its
// environment, so a change of either is a restart. The startup converge
// (AdoptSweeper.ConvergeOnStart) then renders every credential file the
// workspace owns again: encrypted to the new key, with the new storage pair
// in a file-upload pipeline's. A file someone committed by hand is the box's
// (credentials external) and is left as it is. Real rows, real render
// bookkeeping, real fingerprints; only git is in memory.
func TestStartupConvergeFollowsKeyAndStorageChange(t *testing.T) {
	ctx := context.Background()
	f := newMirrorFixture(t, "rerender")
	now := time.Now()

	managed := &workspace.Pipeline{
		CustomerSlug: f.slug, Name: "orders", DisplayName: "Orders", SourceType: "sql_database",
		SourceConfig: []byte(`{"tables":["orders"]}`), SourceCredentials: []byte(`{"connection_string":"postgres://u:s3cret@db.example.com/app"}`),
		DatasetName: "raw", Enabled: true, CreatedAt: now, UpdatedAt: now,
	}
	upload := &workspace.Pipeline{
		CustomerSlug: f.slug, Name: "drops", DisplayName: "Drops", SourceType: workspace.SourceTypeFileUpload,
		SourceConfig: []byte(`{"files":[{"name":"orders","file":"orders.csv"}]}`),
		DatasetName:  "drops", Enabled: true, CreatedAt: now, UpdatedAt: now,
	}
	handEdited := &workspace.Pipeline{
		CustomerSlug: f.slug, Name: "legacy", DisplayName: "Legacy", SourceType: "sql_database",
		SourceConfig: []byte(`{"tables":["legacy"]}`), SourceCredentials: []byte(`{"connection_string":"postgres://u:old@db.example.com/app"}`),
		DatasetName: "legacy", Enabled: true, CreatedAt: now, UpdatedAt: now,
	}
	for _, p := range []*workspace.Pipeline{managed, upload, handEdited} {
		if err := f.r.CreatePipeline(ctx, p); err != nil {
			t.Fatal(err)
		}
	}

	oldKey, err := age.GenerateX25519Identity() //nolint:staticcheck // SA1019: the box key is X25519 (see encryptAge).
	if err != nil {
		t.Fatal(err)
	}
	newKey, err := age.GenerateX25519Identity() //nolint:staticcheck // SA1019: the box key is X25519 (see encryptAge).
	if err != nil {
		t.Fatal(err)
	}
	oldS3 := core.S3Config{Bucket: "lake", Endpoint: "https://s3.example.com", AccessKeyID: "OLDKEYID", SecretAccessKey: "old-secret"}
	newS3 := core.S3Config{Bucket: "lake", Endpoint: "https://s3.example.com", AccessKeyID: "NEWKEYID", SecretAccessKey: "new-secret"}

	// The process before the change renders every file.
	before := f.boxProcess(oldKey.Recipient().String(), oldS3)
	if err := before.SyncCustomer(ctx, f.slug, nil); err != nil {
		t.Fatal(err)
	}
	files := f.git.repo("pipelines")
	for _, p := range []string{"orders", "drops", "legacy"} {
		decryptAge(t, oldKey, files["pipelines/"+p+".credentials.age"])
	}
	if got := decryptAge(t, oldKey, files["pipelines/drops.credentials.age"]); !strings.Contains(got, "OLDKEYID") {
		t.Fatalf("file-upload credentials carry no storage pair: %s", got)
	}
	// Someone commits the legacy pipeline's credentials by hand.
	const foreign = "-----BEGIN AGE ENCRYPTED FILE-----\nhand-made\n-----END AGE ENCRYPTED FILE-----\n"
	files["pipelines/legacy.credentials.age"] = foreign

	// The control: a plain sweep of the new process renders nothing again,
	// so what follows is the startup converge's doing.
	after := f.boxProcess(newKey.Recipient().String(), newS3)
	runSweeps(t, after, f.slug, false)
	decryptAge(t, oldKey, files["pipelines/orders.credentials.age"])

	// The restart: a new process with the new key and storage pair.
	runSweeps(t, after, f.slug, true)

	if got := decryptAge(t, newKey, files["pipelines/orders.credentials.age"]); !strings.Contains(got, "s3cret") {
		t.Errorf("orders credentials after the change: %s", got)
	}
	got := decryptAge(t, newKey, files["pipelines/drops.credentials.age"])
	if !strings.Contains(got, "NEWKEYID") || strings.Contains(got, "OLDKEYID") {
		t.Errorf("file-upload credentials after the storage change: %s", got)
	}
	if files["pipelines/legacy.credentials.age"] != foreign {
		t.Error("the hand-committed credential file was rewritten")
	}
	if p, _ := f.r.GetPipeline(ctx, handEdited.ID); !p.CredentialsExternal {
		t.Error("the hand-committed credential file did not make the pipeline's credentials external")
	}

	// A restart with nothing changed commits nothing.
	snapshot := map[string]string{}
	for k, v := range files {
		snapshot[k] = v
	}
	runSweeps(t, f.boxProcess(newKey.Recipient().String(), newS3), f.slug, true)
	for k, v := range snapshot {
		if files[k] != v {
			t.Errorf("an unchanged restart rewrote %s", k)
		}
	}
}

// boxProcess is the pipeline mirror of a box workspace-api process started
// with this age key and storage pair, over f's rows and git.
func (f *mirrorFixture) boxProcess(agePublicKey string, s3 core.S3Config) *workspace.PipelineMirror {
	ws := workspace.Workspace{Slug: f.slug}
	ws.OnVM = true
	ws.CustomerDomain = "*.customer.example.com"
	ws.EffectiveS3 = s3
	creds := &workspace.StaticBoxCredentials{Slug: f.slug, GitUsername: "admin", GitToken: "tok", AgePublicKey: agePublicKey}
	return &workspace.PipelineMirror{
		Workspaces: &workspace.StaticResolver{Workspace: ws}, Credentials: creds, Pipelines: f.r,
		AgeKeys: creds, Renders: f.r, Fingerprint: crypto.NewHMACFingerprinter([]byte("0123456789abcdef0123456789abcdef")),
		PipelineCredentials: f.r, DefinitionRenders: f.r, Ownership: f.r, RenderPending: f.r, Connections: f.r,
		NewClient: func(string, string, string) workspace.RepoFileClient { return f.git },
	}
}

// runSweeps runs a process's first sweep, and its startup converge when
// convergeOnStart.
func runSweeps(t *testing.T, m *workspace.PipelineMirror, slug string, convergeOnStart bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &workspace.AdoptSweeper{
		Workspaces: &oneSweep{slug: slug, cancel: cancel}, Mirror: m, ConvergeOnStart: convergeOnStart,
		Logger: slog.New(slog.NewTextHandler(testWriter{t}, nil)),
	}
	s.Run(ctx, time.Millisecond)
}

// oneSweep lists one workspace in the first sweep, and ends the sweeper's
// Run at the second (whose context the first's queries must not see end).
type oneSweep struct {
	slug   string
	cancel func()
	n      int
}

func (o *oneSweep) ListVMWorkspaceSlugs(context.Context) ([]string, error) {
	if o.n++; o.n > 1 {
		o.cancel()
		return nil, nil
	}
	return []string{o.slug}, nil
}

func decryptAge(t *testing.T, id *age.X25519Identity, armored string) string {
	t.Helper()
	r, err := age.Decrypt(armor.NewReader(strings.NewReader(armored)), id)
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
