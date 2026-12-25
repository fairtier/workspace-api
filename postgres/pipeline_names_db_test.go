package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

// Gated on TEST_DATABASE_URL like the other DB tests.

// Migration 000015: every pipeline takes the stem of the path its file is
// rendered at as its name, so no file moves, and its old name becomes its
// display name. The first nine are the demo workspace's pipelines with the
// stems their files have; the rest are the cases a stem or a name can be.
func TestPipelineNamesMigration(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	slug := fmt.Sprintf("names-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM pipelines WHERE customer_slug = $1`, slug)
		if err := Migrate(db); err != nil {
			t.Errorf("migrate back up: %v", err)
		}
	})
	migrateTo(t, db, 14)

	long := strings.Repeat("abcdefghij", 7) // 70
	cases := []struct {
		display, path, want string
	}{
		{"Basic Auth test", "pipelines/basic-auth-test.yaml", "basic-auth-test"},
		{"google-sheet-test", "pipelines/google-sheet-test.yaml", "google-sheet-test"},
		{"incremental-posts", "pipelines/incremental-posts.yaml", "incremental-posts"},
		{"jsonplaceholder-posts", "pipelines/jsonplaceholder-posts.yaml", "jsonplaceholder-posts"},
		{"merge check 2", "pipelines/merge-check-2.yaml", "merge-check-2"},
		{"My File", "pipelines/my-file.yaml", "my-file"},
		{"NYC Taxi Trips", "pipelines/nyc-taxi-trips.yaml", "nyc-taxi-trips"},
		{"Taxi Zones", "pipelines/taxi-zones.yaml", "taxi-zones"},
		{"test", "pipelines/test.yaml", "test"},
		// A collision the renderer suffixed keeps its path.
		{"Sync", "pipelines/sync-11111111.yaml", "sync-11111111"},
		// A hand-imported path that is no label is slugged.
		{"Hand made", "pipelines/Hand_Made.yaml", "hand-made"},
		// A stem longer than a label is cut to 63, without a trailing dash.
		{"Long", "pipelines/" + long + ".yaml", long[:63]},
		{"Long dash", "pipelines/" + strings.Repeat("a", 62) + "-bcd.yaml", strings.Repeat("a", 62)},
		// No render row: what the renderer would name it (nameFileSlug).
		{"Orders EU", "", "orders-eu"},
		{"Účty", "", "ty"},
	}
	ids := map[string]string{}
	for _, c := range cases {
		var id string
		if err := db.QueryRow(
			`INSERT INTO pipelines (customer_slug, name, source_type, dataset_name) VALUES ($1, $2, 'rest_api', 'ds') RETURNING id`,
			slug, c.display,
		).Scan(&id); err != nil {
			t.Fatalf("insert %q: %v", c.display, err)
		}
		ids[c.display] = id
		if c.path != "" {
			if _, err := db.Exec(`INSERT INTO pipeline_definition_renders (pipeline_id, path, blob_sha) VALUES ($1, $2, 'sha')`, id, c.path); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Nothing usable and no render row: the id's first 8.
	var noName string
	if err := db.QueryRow(`INSERT INTO pipelines (customer_slug, name, source_type, dataset_name) VALUES ($1, '日本', 'rest_api', 'ds') RETURNING id`, slug).Scan(&noName); err != nil {
		t.Fatal(err)
	}
	// Two rows wanting one name: the one whose file is at it keeps it.
	var atPath, unrendered string
	if err := db.QueryRow(`INSERT INTO pipelines (customer_slug, name, source_type, dataset_name) VALUES ($1, 'Orders', 'rest_api', 'ds') RETURNING id`, slug).Scan(&atPath); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO pipeline_definition_renders (pipeline_id, path, blob_sha) VALUES ($1, 'pipelines/orders.yaml', 'sha')`, atPath); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`INSERT INTO pipelines (customer_slug, name, source_type, dataset_name) VALUES ($1, 'orders!', 'rest_api', 'ds') RETURNING id`, slug).Scan(&unrendered); err != nil {
		t.Fatal(err)
	}

	migrateTo(t, db, 15)

	nameOf := func(id string) (name, display string) {
		t.Helper()
		if err := db.QueryRow(`SELECT name, display_name FROM pipelines WHERE id = $1`, id).Scan(&name, &display); err != nil {
			t.Fatal(err)
		}
		return name, display
	}
	for _, c := range cases {
		name, display := nameOf(ids[c.display])
		if name != c.want || display != c.display {
			t.Errorf("%q (%s): name, display = %q, %q, want %q, %q", c.display, c.path, name, display, c.want, c.display)
		}
		if !workspace.ValidPipelineName(name) {
			t.Errorf("%q: %q is not a valid name", c.display, name)
		}
	}
	if name, _ := nameOf(noName); name != noName[:8] {
		t.Errorf("no usable characters: name = %q, want %q", name, noName[:8])
	}
	if name, _ := nameOf(atPath); name != "orders" {
		t.Errorf("the row at pipelines/orders.yaml: name = %q", name)
	}
	if name, _ := nameOf(unrendered); name != "orders-"+unrendered[:8] {
		t.Errorf("the other: name = %q, want orders-%s", name, unrendered[:8])
	}

	// Fixed at create, and always a label.
	if _, err := db.Exec(`UPDATE pipelines SET name = 'renamed' WHERE id = $1`, atPath); err == nil {
		t.Error("a name change was accepted")
	}
	if _, err := db.Exec(`UPDATE pipelines SET display_name = 'Orders (EU)' WHERE id = $1`, atPath); err != nil {
		t.Errorf("a display rename was refused: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO pipelines (customer_slug, name, display_name, source_type, dataset_name) VALUES ($1, 'Not_A_Label', 'x', 'rest_api', 'ds')`, slug); err == nil {
		t.Error("a name that is no label was accepted")
	}

	// Down: the display name is the name again.
	migrateTo(t, db, 14)
	var back string
	if err := db.QueryRow(`SELECT name FROM pipelines WHERE id = $1`, ids["NYC Taxi Trips"]).Scan(&back); err != nil || back != "NYC Taxi Trips" {
		t.Errorf("after down: name = %q, %v", back, err)
	}
}

func TestPipelineNames(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	ctx := context.Background()
	slug := fmt.Sprintf("byname-%d", time.Now().UnixNano())
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM pipelines WHERE customer_slug = $1`, slug) })
	r := &Repository{DB: db}

	create := func(t *testing.T, name, display string) *workspace.Pipeline {
		t.Helper()
		p := &workspace.Pipeline{CustomerSlug: slug, Name: name, DisplayName: display, SourceType: "rest_api", SourceConfig: []byte(`{}`), DatasetName: "raw_" + name, CreatedAt: time.Now(), UpdatedAt: time.Now()}
		if err := r.CreatePipeline(ctx, p); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		return p
	}

	t.Run("get by name, update keeps it", func(t *testing.T) {
		p := create(t, "orders", "Orders")
		got, err := r.GetPipelineByName(ctx, slug, "orders")
		if err != nil || got.ID != p.ID || got.DisplayName != "Orders" {
			t.Fatalf("got %+v, %v", got, err)
		}
		if _, err := r.GetPipelineByName(ctx, "someone-else", "orders"); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Fatalf("another workspace: err = %v", err)
		}
		got.DisplayName = "Orders (EU)"
		got.Name = "ignored"
		if err := r.UpdatePipeline(ctx, got); err != nil {
			t.Fatal(err)
		}
		again, err := r.GetPipeline(ctx, p.ID)
		if err != nil || again.Name != "orders" || again.DisplayName != "Orders (EU)" {
			t.Fatalf("after update: %+v, %v", again, err)
		}
		if err := r.CreatePipeline(ctx, &workspace.Pipeline{CustomerSlug: slug, Name: "orders", DisplayName: "Other", SourceType: "rest_api", SourceConfig: []byte(`{}`), DatasetName: "x"}); !errors.Is(err, workspace.ErrPipelineAlreadyExists) {
			t.Fatalf("a second orders: err = %v", err)
		}
		if err := r.DeletePipeline(ctx, p.ID); err != nil {
			t.Fatal(err)
		}
	})

	// orders deleted, orders created again: a new pipeline. A new uid, a new
	// dlt name (so no load state of the old one), no run history.
	t.Run("delete orders, recreate orders, first run starts fresh", func(t *testing.T) {
		old := create(t, "orders", "Orders")
		if err := r.CreatePipelineRun(ctx, &workspace.PipelineRun{PipelineID: old.ID, Status: "success"}); err != nil {
			t.Fatal(err)
		}
		if err := r.DeletePipeline(ctx, old.ID); err != nil {
			t.Fatal(err)
		}
		fresh := create(t, "orders", "Orders")
		if fresh.ID == old.ID || fresh.DltName == old.DltName || fresh.DltName != workspace.IDDltName(fresh.ID) {
			t.Fatalf("old %s/%s, fresh %s/%s", old.ID, old.DltName, fresh.ID, fresh.DltName)
		}
		runs, err := r.ListRecentRuns(ctx, fresh.ID, 10)
		if err != nil || len(runs) != 0 {
			t.Fatalf("runs = %+v, %v", runs, err)
		}
		if err := r.DeletePipeline(ctx, fresh.ID); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("import without an id mints one", func(t *testing.T) {
		p := &workspace.Pipeline{CustomerSlug: slug, Name: "from-git", DisplayName: "From git", SourceType: "rest_api", SourceConfig: []byte(`{}`), DatasetName: "raw_git", Enabled: true, CreatedAt: time.Now(), UpdatedAt: time.Now()}
		if err := r.ImportPipeline(ctx, p); err != nil {
			t.Fatal(err)
		}
		if p.ID == "" || p.DltName != workspace.IDDltName(p.ID) {
			t.Fatalf("id %q, dlt name %q", p.ID, p.DltName)
		}
		got, err := r.GetPipelineByName(ctx, slug, "from-git")
		if err != nil || got.ID != p.ID {
			t.Fatalf("got %+v, %v", got, err)
		}
	})
}
