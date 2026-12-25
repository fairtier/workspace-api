package workspace_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

func TestValidPipelineName(t *testing.T) {
	for _, ok := range []string{"a", "orders", "nyc-taxi-trips", "merge-check-2", "a--b", "0", strings.Repeat("a", 63)} {
		if !workspace.ValidPipelineName(ok) {
			t.Errorf("ValidPipelineName(%q) = false, want true", ok)
		}
	}
	for _, bad := range []string{"", "-a", "a-", "Orders", "my_file", "a.b", "a b", "účty", strings.Repeat("a", 64), "../x"} {
		if workspace.ValidPipelineName(bad) {
			t.Errorf("ValidPipelineName(%q) = true, want false", bad)
		}
	}
}

func TestDerivePipelineName(t *testing.T) {
	for in, want := range map[string]string{
		"NYC Taxi Trips":          "nyc-taxi-trips",
		"Basic Auth test":         "basic-auth-test",
		"My File":                 "my-file",
		"Účty":                    "ucty",
		"Přehled tržeb 2026":      "prehled-trzeb-2026",
		"Straße / Łódź":           "strasse-lodz",
		"merge-0.27-check":        "merge-0-27-check",
		"日本":                      "",
		"  --  ":                  "",
		strings.Repeat("ab ", 40): strings.TrimRight(strings.Repeat("ab-", 21), "-"),
	} {
		got := workspace.DerivePipelineName(in)
		if got != want {
			t.Errorf("DerivePipelineName(%q) = %q, want %q", in, got, want)
		}
		if got != "" && !workspace.ValidPipelineName(got) {
			t.Errorf("DerivePipelineName(%q) = %q is not a valid name", in, got)
		}
	}
}

// nameSvc is a PipelineService over rows held in memory, enough for the
// create/update/get name rules.
func nameSvc(rows *[]workspace.Pipeline) *workspace.PipelineService {
	return &workspace.PipelineService{
		Workspaces: &mockCustomerReader{
			getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
				return &workspace.Workspace{Slug: "acme"}, nil
			},
		},
		Pipelines: &mockPipelineRepo{
			listPipelinesByCustomerFn: func(_ context.Context, slug string) ([]workspace.Pipeline, error) {
				var out []workspace.Pipeline
				for _, r := range *rows {
					if r.CustomerSlug == slug {
						out = append(out, r)
					}
				}
				return out, nil
			},
			createPipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
				for _, r := range *rows {
					if r.Name == p.Name {
						return workspace.ErrPipelineAlreadyExists
					}
				}
				p.ID = workspace.PipelineID("p" + p.Name)
				p.CustomerSlug = "acme"
				*rows = append(*rows, *p)
				return nil
			},
			getPipelineFn: func(_ context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
				for _, r := range *rows {
					if r.ID == id {
						c := r
						return &c, nil
					}
				}
				return nil, workspace.ErrPipelineNotFound
			},
			updatePipelineFn: func(_ context.Context, p *workspace.Pipeline) error {
				for i := range *rows {
					if (*rows)[i].ID == p.ID {
						(*rows)[i] = *p
					}
				}
				return nil
			},
			listRecentRunsFn: func(context.Context, workspace.PipelineID, int) ([]workspace.PipelineRun, error) {
				return nil, nil
			},
		},
		Logger: slog.Default(),
	}
}

func restPipeline(name, display string) *workspace.Pipeline {
	return &workspace.Pipeline{
		Name: name, DisplayName: display,
		SourceType:   "rest_api",
		SourceConfig: json.RawMessage(`{"client":{"base_url":"https://example.com"},"resources":[{"name":"users","endpoint":{"path":"users"}}]}`),
		DatasetName:  "raw",
	}
}

func TestPipelineService_Names(t *testing.T) {
	ctx := context.Background()

	t.Run("create derives a free name from the display name", func(t *testing.T) {
		rows := []workspace.Pipeline{{ID: "p0", CustomerSlug: "acme", Name: "ucty", DisplayName: "Účty (old)"}}
		svc := nameSvc(&rows)
		got, err := svc.CreatePipeline(ctx, "u1", restPipeline("", "Účty"))
		if err != nil {
			t.Fatal(err)
		}
		if got.Name != "ucty-2" || got.DisplayName != "Účty" {
			t.Fatalf("name, display = %q, %q, want ucty-2, Účty", got.Name, got.DisplayName)
		}
	})
	t.Run("create takes a name given, and shows it when there is no display name", func(t *testing.T) {
		rows := []workspace.Pipeline{}
		got, err := nameSvc(&rows).CreatePipeline(ctx, "u1", restPipeline("orders", ""))
		if err != nil {
			t.Fatal(err)
		}
		if got.Name != "orders" || got.DisplayName != "orders" {
			t.Fatalf("name, display = %q, %q", got.Name, got.DisplayName)
		}
	})
	t.Run("create refuses a name that is not a DNS label", func(t *testing.T) {
		rows := []workspace.Pipeline{}
		_, err := nameSvc(&rows).CreatePipeline(ctx, "u1", restPipeline("Orders_EU", "Orders"))
		var invalid *workspace.ErrInvalidSourceConfig
		if !errors.As(err, &invalid) || invalid.Field != "slug" || len(rows) != 0 {
			t.Fatalf("err = %v, rows = %v; want a slug field error and nothing created", err, rows)
		}
	})
	t.Run("update renames the display name and keeps the name", func(t *testing.T) {
		rows := []workspace.Pipeline{}
		svc := nameSvc(&rows)
		created, err := svc.CreatePipeline(ctx, "u1", restPipeline("orders", "Orders"))
		if err != nil {
			t.Fatal(err)
		}
		edit := restPipeline("", "Orders (EU)")
		edit.ID = created.ID
		got, err := svc.UpdatePipeline(ctx, "u1", edit)
		if err != nil {
			t.Fatal(err)
		}
		if got.Name != "orders" || rows[0].Name != "orders" || rows[0].DisplayName != "Orders (EU)" {
			t.Fatalf("after rename: %+v", rows[0])
		}
		// An empty display name keeps the current one.
		edit = restPipeline("", "")
		edit.ID = created.ID
		if _, err := svc.UpdatePipeline(ctx, "u1", edit); err != nil {
			t.Fatal(err)
		}
		if rows[0].DisplayName != "Orders (EU)" {
			t.Fatalf("display name = %q, want it kept", rows[0].DisplayName)
		}
	})
	t.Run("update refuses a name change and saves nothing", func(t *testing.T) {
		rows := []workspace.Pipeline{}
		svc := nameSvc(&rows)
		created, err := svc.CreatePipeline(ctx, "u1", restPipeline("orders", "Orders"))
		if err != nil {
			t.Fatal(err)
		}
		edit := restPipeline("orders-eu", "Orders")
		edit.ID = created.ID
		edit.Schedule = "0 6 * * *"
		_, err = svc.UpdatePipeline(ctx, "u1", edit)
		var invalid *workspace.ErrInvalidSourceConfig
		if !errors.As(err, &invalid) || invalid.Field != "slug" {
			t.Fatalf("err = %v, want a slug field error", err)
		}
		if rows[0].Name != "orders" || rows[0].Schedule != "" {
			t.Fatalf("row changed: %+v", rows[0])
		}
		// The name the pipeline has is a precondition that holds.
		edit.Name = "orders"
		if _, err := svc.UpdatePipeline(ctx, "u1", edit); err != nil {
			t.Fatalf("update with its own name: %v", err)
		}
	})
	t.Run("get by name, within the caller's workspace", func(t *testing.T) {
		rows := []workspace.Pipeline{
			{ID: "p1", CustomerSlug: "acme", Name: "orders", DisplayName: "Orders"},
			{ID: "p2", CustomerSlug: "evil", Name: "secrets", DisplayName: "Secrets"},
		}
		svc := nameSvc(&rows)
		got, _, err := svc.GetPipelineByName(ctx, "u1", "orders")
		if err != nil || got.ID != "p1" {
			t.Fatalf("got %+v, %v", got, err)
		}
		for _, name := range []string{"secrets", "Orders", "nope", ""} {
			if _, _, err := svc.GetPipelineByName(ctx, "u1", name); !errors.Is(err, workspace.ErrPipelineNotFound) {
				t.Errorf("GetPipelineByName(%q) err = %v, want not found", name, err)
			}
		}
	})
}

// A worker that knows a pipeline only by its file reports it by dlt_name;
// with an id, the id decides and the dlt_name must agree.
func TestPipelineService_ReportPipelineRunByDltName(t *testing.T) {
	ctx := context.Background()
	rows := []workspace.Pipeline{
		{ID: "11111111-1111-4111-8111-111111111111", CustomerSlug: "acme", Name: "orders", DisplayName: "Orders", DltName: "orders_state"},
		{ID: "22222222-2222-4222-8222-222222222222", CustomerSlug: "evil", Name: "theirs", DisplayName: "Theirs", DltName: "theirs_state"},
	}
	var created []workspace.PipelineRun
	svc := nameSvc(&rows)
	repo := svc.Pipelines.(*mockPipelineRepo)
	repo.getPipelineFn = func(_ context.Context, id workspace.PipelineID) (*workspace.Pipeline, error) {
		for i := range rows {
			if rows[i].ID == id {
				return &rows[i], nil
			}
		}
		return nil, workspace.ErrPipelineNotFound
	}
	repo.createPipelineRunFn = func(_ context.Context, run *workspace.PipelineRun) error {
		created = append(created, *run)
		return nil
	}

	if err := svc.ReportPipelineRun(ctx, "acme", &workspace.PipelineRun{PipelineDltName: "orders_state", Status: "success"}); err != nil {
		t.Fatal(err)
	}
	if len(created) != 1 || created[0].PipelineID != rows[0].ID {
		t.Fatalf("created = %+v, want the run on orders", created)
	}
	for _, run := range []workspace.PipelineRun{
		{PipelineDltName: "theirs_state", Status: "success"}, // another workspace's
		{PipelineDltName: "nope", Status: "success"},         // nobody's
		{Status: "success"}, // nothing to go by
		{PipelineID: rows[0].ID, PipelineDltName: "theirs_state", Status: "success"}, // id and dlt_name disagree
	} {
		if err := svc.ReportPipelineRun(ctx, "acme", &run); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Errorf("report %+v: err = %v, want not found", run, err)
		}
	}
	err := svc.ReportPipelineRun(ctx, "acme", &workspace.PipelineRun{PipelineID: rows[0].ID, PipelineDltName: "orders_state", Status: "success"})
	if err != nil || len(created) != 2 || created[1].PipelineID != rows[0].ID {
		t.Fatalf("err = %v, created = %+v", err, created)
	}
}
