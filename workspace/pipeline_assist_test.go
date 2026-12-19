package workspace_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

type mockDrafter struct {
	fn func(ctx context.Context, prompt string) (*workspace.PipelineDraft, error)
}

func (m *mockDrafter) DraftPipeline(ctx context.Context, prompt string) (*workspace.PipelineDraft, error) {
	return m.fn(ctx, prompt)
}

func acmeReader() *mockCustomerReader {
	return &mockCustomerReader{
		getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
			return &workspace.Workspace{Slug: "acme"}, nil
		},
	}
}

func TestPipelineAssistService_DraftPipeline(t *testing.T) {
	validCfg := json.RawMessage(`{"client":{"base_url":"https://api.example.com"},"resources":[{"name":"charges","endpoint":{"path":"charges"}}]}`)

	t.Run("not configured when drafter nil", func(t *testing.T) {
		svc := &workspace.PipelineAssistService{Workspaces: acmeReader()}
		_, err := svc.DraftPipeline(context.Background(), "u1", "load stripe")
		if !errors.Is(err, workspace.ErrDraftNotConfigured) {
			t.Fatalf("want ErrDraftNotConfigured, got %v", err)
		}
	})

	t.Run("empty prompt rejected", func(t *testing.T) {
		svc := &workspace.PipelineAssistService{
			Workspaces: acmeReader(),
			Drafter:    &mockDrafter{fn: func(context.Context, string) (*workspace.PipelineDraft, error) { return nil, nil }},
		}
		_, err := svc.DraftPipeline(context.Background(), "u1", "   ")
		var invalid *workspace.ErrInvalidSourceConfig
		if !errors.As(err, &invalid) || invalid.Field != "prompt" {
			t.Fatalf("want invalid prompt field, got %v", err)
		}
	})

	t.Run("happy path defaults write_disposition", func(t *testing.T) {
		svc := &workspace.PipelineAssistService{
			Workspaces: acmeReader(),
			Drafter: &mockDrafter{fn: func(context.Context, string) (*workspace.PipelineDraft, error) {
				return &workspace.PipelineDraft{
					Name:         "Stripe",
					SourceType:   "rest_api",
					DatasetName:  "stripe",
					SourceConfig: validCfg,
					Notes:        "Provide your Stripe API key.",
				}, nil
			}},
		}
		draft, err := svc.DraftPipeline(context.Background(), "u1", "load stripe charges")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if draft.WriteDisposition != "append" {
			t.Fatalf("want write_disposition defaulted to append, got %q", draft.WriteDisposition)
		}
	})

	t.Run("a reserved dataset name is left for the user to choose", func(t *testing.T) {
		svc := &workspace.PipelineAssistService{
			Workspaces: acmeReader(),
			Drafter: &mockDrafter{fn: func(context.Context, string) (*workspace.PipelineDraft, error) {
				return &workspace.PipelineDraft{SourceType: "rest_api", DatasetName: "Backups", SourceConfig: validCfg, Notes: "Add your key."}, nil
			}},
		}
		draft, err := svc.DraftPipeline(context.Background(), "u1", "load my backups")
		if err != nil {
			t.Fatalf("the rest of the draft is still useful: %v", err)
		}
		if draft.DatasetName != "" || !strings.HasPrefix(draft.Notes, "Add your key. ") || !strings.Contains(draft.Notes, "reserved") {
			t.Fatalf("want no dataset name and the reason in the notes, got %+v", draft)
		}
	})

	t.Run("invalid drafted config comes back with the error in the notes", func(t *testing.T) {
		// A draft that would fail the save is neither dropped nor repaired:
		// the person gets the model's config and the save's own error.
		cfg := json.RawMessage(`{"client":{"base_url":"https://api.example.com/"},"resources":[{"name":"charges","endpoint":{"path":"charges:search"}}]}`)
		svc := &workspace.PipelineAssistService{
			Workspaces: acmeReader(),
			Drafter: &mockDrafter{fn: func(context.Context, string) (*workspace.PipelineDraft, error) {
				return &workspace.PipelineDraft{
					Name: "Charges", SourceType: "rest_api", DatasetName: "charges",
					SourceConfig: cfg, Notes: "Uses bearer auth.",
				}, nil
			}},
		}
		draft, err := svc.DraftPipeline(context.Background(), "u1", "load something")
		if err != nil {
			t.Fatalf("an invalid draft must come back, not fail: %v", err)
		}
		if string(draft.SourceConfig) != string(cfg) {
			t.Errorf("draft config was changed: %s", draft.SourceConfig)
		}
		if !strings.HasPrefix(draft.Notes, "Uses bearer auth. ") ||
			!strings.Contains(draft.Notes, "This draft does not pass validation yet: resources[0].endpoint.path") {
			t.Errorf("notes do not carry the validation error: %q", draft.Notes)
		}
		if strings.Contains(draft.Notes, "charges:search") {
			t.Errorf("notes echo the value: %q", draft.Notes)
		}
	})

	t.Run("a draft merging without a primary key is noted against the pipeline disposition", func(t *testing.T) {
		svc := &workspace.PipelineAssistService{
			Workspaces: acmeReader(),
			Drafter: &mockDrafter{fn: func(context.Context, string) (*workspace.PipelineDraft, error) {
				return &workspace.PipelineDraft{
					Name: "Users", SourceType: "rest_api", DatasetName: "users", WriteDisposition: "merge",
					SourceConfig: json.RawMessage(`{"client":{"base_url":"https://api.example.com/"},"resources":["users"]}`),
				}, nil
			}},
		}
		draft, err := svc.DraftPipeline(context.Background(), "u1", "upsert users")
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(draft.Notes, "primary_key") {
			t.Errorf("notes = %q, want the merge key error", draft.Notes)
		}
	})

	t.Run("unsupported request returns reason and skips validation", func(t *testing.T) {
		svc := &workspace.PipelineAssistService{
			Workspaces: acmeReader(),
			Drafter: &mockDrafter{fn: func(context.Context, string) (*workspace.PipelineDraft, error) {
				// A refusal draft carries no config at all — validation of the
				// (absent) source_config must not reject it.
				return &workspace.PipelineDraft{
					SourceType:        "unsupported",
					UnsupportedReason: "Oracle databases are not supported; only PostgreSQL is reachable.",
					Notes:             "Consider exporting to CSV and using file upload.",
				}, nil
			}},
		}
		draft, err := svc.DraftPipeline(context.Background(), "u1", "extract from our Oracle DB")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if draft.UnsupportedReason == "" {
			t.Fatal("want UnsupportedReason set")
		}
		if draft.SourceType != "" || draft.WriteDisposition != "" {
			t.Fatalf("refusal draft must carry no pre-fill, got source_type=%q write_disposition=%q", draft.SourceType, draft.WriteDisposition)
		}
		if draft.Notes == "" {
			t.Fatal("want notes preserved on refusal")
		}
	})

	t.Run("unsupported source_type without reason gets a generic one", func(t *testing.T) {
		svc := &workspace.PipelineAssistService{
			Workspaces: acmeReader(),
			Drafter: &mockDrafter{fn: func(context.Context, string) (*workspace.PipelineDraft, error) {
				return &workspace.PipelineDraft{SourceType: "unsupported"}, nil
			}},
		}
		draft, err := svc.DraftPipeline(context.Background(), "u1", "do the impossible")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if draft.UnsupportedReason == "" {
			t.Fatal("want a generic UnsupportedReason when the model omitted one")
		}
	})

	t.Run("rate limited", func(t *testing.T) {
		svc := &workspace.PipelineAssistService{
			Workspaces: acmeReader(),
			Limiter:    workspace.NewMemoryRateLimiter(1, time.Minute),
			Drafter: &mockDrafter{fn: func(context.Context, string) (*workspace.PipelineDraft, error) {
				return &workspace.PipelineDraft{SourceType: "rest_api", SourceConfig: validCfg}, nil
			}},
		}
		if _, err := svc.DraftPipeline(context.Background(), "u1", "p"); err != nil {
			t.Fatalf("first call should pass: %v", err)
		}
		_, err := svc.DraftPipeline(context.Background(), "u1", "p")
		if !errors.Is(err, workspace.ErrDraftRateLimited) {
			t.Fatalf("want ErrDraftRateLimited, got %v", err)
		}
	})
}

func TestMemoryRateLimiter(t *testing.T) {
	t.Run("non-positive max disables limiting", func(t *testing.T) {
		l := workspace.NewMemoryRateLimiter(0, time.Minute)
		for range 5 {
			if !l.Allow("k") {
				t.Fatalf("disabled limiter must always allow")
			}
		}
	})

	t.Run("caps per window then resets", func(t *testing.T) {
		l := workspace.NewMemoryRateLimiter(2, time.Minute)
		if !l.Allow("k") {
			t.Fatal("first allowed")
		}
		if !l.Allow("k") {
			t.Fatal("second allowed")
		}
		if l.Allow("k") {
			t.Fatal("third within window should be blocked")
		}
		// separate key has its own bucket
		if !l.Allow("other") {
			t.Fatal("distinct key should be allowed")
		}
	})
}
