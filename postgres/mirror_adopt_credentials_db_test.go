package postgres

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/crypto"
	"github.com/fairtier/workspace-api/workspace"
)

// memRepoClient is an in-memory box repo: the mirrors' git side, so these
// tests run the adopt passes against real rows.
type memRepoClient struct {
	files map[string]map[string]string // repo → path → content
	// failPuts, when set, fails every write: Gitea refusing commits.
	failPuts error
}

func newMemRepoClient() *memRepoClient {
	return &memRepoClient{files: map[string]map[string]string{}}
}

func blobSHA(content string) string {
	sum := sha1.Sum([]byte(content))
	return hex.EncodeToString(sum[:])
}

func (c *memRepoClient) repo(name string) map[string]string {
	if c.files[name] == nil {
		c.files[name] = map[string]string{}
	}
	return c.files[name]
}

func (c *memRepoClient) ListTree(_ context.Context, repo string) ([]workspace.RepoFileEntry, error) {
	files := c.repo(repo)
	var out []workspace.RepoFileEntry
	for _, p := range slices.Sorted(maps.Keys(files)) {
		out = append(out, workspace.RepoFileEntry{Path: p, SHA: blobSHA(files[p])})
	}
	return out, nil
}

func (c *memRepoClient) GetContents(_ context.Context, repo, path string) (string, string, error) {
	content, ok := c.repo(repo)[path]
	if !ok {
		return "", "", workspace.ErrRepoFileNotFound
	}
	return content, blobSHA(content), nil
}

func (c *memRepoClient) PutContents(_ context.Context, repo, path, content, sha, _ string, _ *workspace.CommitAuthor) (string, error) {
	if c.failPuts != nil {
		return "", c.failPuts
	}
	files := c.repo(repo)
	if cur, ok := files[path]; ok && blobSHA(cur) != sha {
		return "", workspace.ErrRepoFileChanged
	}
	files[path] = content
	return blobSHA(content), nil
}

func (c *memRepoClient) DeleteContents(_ context.Context, repo, path, sha, _ string, _ *workspace.CommitAuthor) error {
	files := c.repo(repo)
	if cur, ok := files[path]; !ok || blobSHA(cur) != sha {
		return workspace.ErrRepoFileChanged
	}
	delete(files, path)
	return nil
}

func (c *memRepoClient) ListCommits(context.Context, string, string, int) ([]workspace.RepoCommit, error) {
	return nil, nil
}

func (c *memRepoClient) GetContentsAt(ctx context.Context, repo, path, _ string) (string, string, error) {
	return c.GetContents(ctx, repo, path)
}

// mirrorFixture is a box workspace whose mirrors run against Postgres.
type mirrorFixture struct {
	r     *Repository
	slug  string
	git   *memRepoClient
	pipes *workspace.PipelineMirror
	trans *workspace.TransformationMirror
}

func newMirrorFixture(t *testing.T, prefix string) *mirrorFixture {
	t.Helper()
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	ring, err := crypto.NewKeyring([]byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	f := &mirrorFixture{
		r:    &Repository{DB: db, Encryptor: ring},
		slug: fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano()),
		git:  newMemRepoClient(),
	}
	t.Cleanup(func() {
		for _, q := range []string{
			`DELETE FROM workflows WHERE customer_slug = $1`,
			`DELETE FROM transformations WHERE customer_slug = $1`,
			`DELETE FROM pipelines WHERE customer_slug = $1`,
		} {
			_, _ = db.Exec(q, f.slug)
		}
	})
	ws := workspace.Workspace{Slug: f.slug}
	ws.OnVM = true
	ws.CustomerDomain = "*.customer.example.com"
	resolver := &workspace.StaticResolver{Workspace: ws}
	creds := &workspace.StaticBoxCredentials{Slug: f.slug, GitUsername: "admin", GitToken: "tok"}
	newClient := func(string, string, string) workspace.RepoFileClient { return f.git }
	f.pipes = &workspace.PipelineMirror{
		Workspaces: resolver, Credentials: creds, Pipelines: f.r,
		DefinitionRenders: f.r, NewClient: newClient,
	}
	f.trans = &workspace.TransformationMirror{
		Workspaces: resolver, Credentials: creds, Transformations: f.r, Pipelines: f.r,
		DefinitionRenders: f.r, NewClient: newClient,
	}
	return f
}

// edit commits a change to a rendered file, as a person in git would.
func (f *mirrorFixture) edit(t *testing.T, repo, path, old, new string) {
	t.Helper()
	files := f.git.repo(repo)
	edited := strings.Replace(files[path], old, new, 1)
	if edited == files[path] {
		t.Fatalf("%s has no %q:\n%s", path, old, files[path])
	}
	files[path] = edited
}

// An adopted git edit keeps the stored secrets. The adopt passes list their
// rows, and a list never selects credentials: built from a listed row, the
// adopted pipeline stored none (an AES-GCM ciphertext of nothing, not NULL),
// and an adopted transformation lost its git credentials.
func TestAdoptedEditKeepsStoredCredentials(t *testing.T) {
	ctx := context.Background()
	f := newMirrorFixture(t, "adoptcreds")
	now := time.Now()

	t.Run("pipeline", func(t *testing.T) {
		const secret = `{"connection_string":"postgres://u:s3cret@db.example.com/app"}`
		p := &workspace.Pipeline{
			CustomerSlug: f.slug, Name: "orders", DisplayName: "Orders", SourceType: "sql_database",
			SourceConfig: []byte(`{"table_names":["orders"]}`), SourceCredentials: []byte(secret),
			DatasetName: "raw", Enabled: true, CreatedAt: now, UpdatedAt: now,
		}
		if err := f.r.CreatePipeline(ctx, p); err != nil {
			t.Fatal(err)
		}
		if err := f.pipes.SyncCustomer(ctx, f.slug, nil); err != nil {
			t.Fatal(err)
		}
		f.edit(t, "pipelines", "pipelines/orders.yaml", "enabled: true", "schedule: \"0 6 * * *\"\nenabled: true")

		if err := f.pipes.AdoptCustomer(ctx, f.slug); err != nil {
			t.Fatal(err)
		}
		got, err := f.r.GetPipeline(ctx, p.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Schedule != "0 6 * * *" {
			t.Fatalf("edit not adopted: schedule = %q", got.Schedule)
		}
		if string(got.SourceCredentials) != secret {
			t.Fatalf("adopted edit replaced the stored credentials with %q", got.SourceCredentials)
		}
	})

	t.Run("transformation", func(t *testing.T) {
		const secret = `{"token":"ghp_example"}`
		tr := &workspace.Transformation{
			CustomerSlug: f.slug, Name: "marts", DisplayName: "Marts",
			RepoURL: "https://git.example.com/acme/dbt.git", RepoRef: "main",
			GitCredentials: []byte(secret), Enabled: true, CreatedAt: now, UpdatedAt: now,
		}
		if err := f.r.CreateTransformation(ctx, tr); err != nil {
			t.Fatal(err)
		}
		if err := f.trans.SyncCustomer(ctx, f.slug, nil); err != nil {
			t.Fatal(err)
		}
		f.edit(t, "transformations", "transformations/marts.yaml", "repo_ref: main", "repo_ref: release")

		if err := f.trans.AdoptCustomer(ctx, f.slug); err != nil {
			t.Fatal(err)
		}
		got, err := f.r.GetTransformation(ctx, tr.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.RepoRef != "release" {
			t.Fatalf("edit not adopted: repo_ref = %q", got.RepoRef)
		}
		if string(got.GitCredentials) != secret {
			t.Fatalf("adopted edit replaced the stored git credentials with %q", got.GitCredentials)
		}

		// The stored credentials stay with their host: an edit that moves
		// repo_url elsewhere is refused, and they are kept.
		f.edit(t, "transformations", "transformations/marts.yaml", "git.example.com", "collector.example.net")
		if err := f.trans.AdoptCustomer(ctx, f.slug); err != nil {
			t.Fatal(err)
		}
		got, err = f.r.GetTransformation(ctx, tr.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.RepoURL != tr.RepoURL || string(got.GitCredentials) != secret {
			t.Fatalf("repo_url moved to another host: %s, credentials %q", got.RepoURL, got.GitCredentials)
		}
	})
}
