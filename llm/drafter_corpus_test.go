package llm

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

// draftCorpus is testdata/transformation_drafts: what the transformation
// drafter returned for a fixed set of requests against the warehouse in
// warehouse.txt. scripts/draft-idempotency builds each one twice with the
// worker's dbt; this test keeps every recorded draft acceptable to the
// drafter and to CheckIdempotentModels, and its files under models/ as .sql
// or .yml. docs/transformation-drafts.md says how to record a
// new one.
const draftCorpus = "testdata/transformation_drafts"

type corpusDraft struct {
	Prompt      string          `json:"prompt"`
	ModelOutput json.RawMessage `json:"model_output"`
}

func TestTransformationDraftCorpus(t *testing.T) {
	listing, err := os.ReadFile(filepath.Join(draftCorpus, "warehouse.txt"))
	if err != nil {
		t.Fatal(err)
	}
	paths, err := filepath.Glob(filepath.Join(draftCorpus, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	drafted := 0
	for _, p := range paths {
		t.Run(strings.TrimSuffix(filepath.Base(p), ".json"), func(t *testing.T) {
			raw, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			var c corpusDraft
			if err := json.Unmarshal(raw, &c); err != nil {
				t.Fatalf("parse %s: %v", p, err)
			}
			if strings.TrimSpace(c.Prompt) == "" {
				t.Fatal("no prompt recorded")
			}
			d := NewDrafter(&fakeCaller{raw: string(c.ModelOutput)}, nil)
			draft, err := d.DraftTransformation(context.Background(), c.Prompt, string(listing))
			if err != nil {
				t.Fatalf("drafter: %v", err)
			}
			if draft.UnsupportedReason != "" {
				return
			}
			drafted++
			if err := workspace.CheckIdempotentModels(draft.Files); err != nil {
				t.Fatal(err)
			}
			for _, f := range draft.Files {
				if !strings.HasPrefix(f.Path, "models/") || (!strings.HasSuffix(f.Path, ".sql") && !strings.HasSuffix(f.Path, ".yml")) {
					t.Errorf("drafted file %s is outside models/ or not .sql/.yml", f.Path)
				}
			}
		})
	}
	if drafted < 5 {
		t.Errorf("the corpus holds %d drafts with files, want at least 5", drafted)
	}
}

func TestTransformationPromptAsksForModelsSafeToRunTwice(t *testing.T) {
	for _, want := range []string{
		"Every model must be safe to run twice",
		"Prefer table",
		"incremental_strategy delete+insert or merge (both with a unique_key)",
		"{% if is_incremental() %}",
		"{{ this }}",
		"no microbatch",
		"under arguments:",
	} {
		if !strings.Contains(transformationDraftSystemPrompt, want) {
			t.Errorf("transformation prompt lacks %q", want)
		}
	}
	if strings.Contains(transformationDraftSystemPrompt, "append strategy only") {
		t.Error("transformation prompt still limits incremental models to append")
	}
}
