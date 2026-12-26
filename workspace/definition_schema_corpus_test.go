package workspace

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// definitionSchemaGaps are the corpus files the published schemas accept and
// the workspace refuses: the rules a JSON Schema cannot state, or can state
// only by giving up the messages the validator gives. Each one names why. A
// file in a gap/ directory must be listed here, and every entry must have its
// file. It lists every kind of gap known, each with a file; within a kind
// there are corner cases without one (a cron step past int range, a range
// of Unicode-only whitespace).
var definitionSchemaGaps = map[string]string{
	// References: what the file names must exist in the workspace.
	"workflow/gap/unknown-pipeline.yaml":    "a step names a pipeline or transformation the workspace has (connection: likewise names a connection)",
	"workflow/gap/step-by-id.yaml":          "a step names its target by name: an id has a name's form, and no target is named so",
	"transformation/gap/trigger-by-id.yaml": "trigger_after_pipeline names a pipeline the workspace has, by name: an id has a name's form",
	// Rules about the value that a pattern cannot carry.
	"pipeline/gap/reserved-dataset.yaml":           "a dataset name whose folder, as dlt names it, the workspace keeps for its own files",
	"pipeline/gap/duckdb-write-query.yaml":         "a duckdb table query that is not a single read",
	"pipeline/gap/filesystem-private-host.yaml":    "an http(s) bucket_url whose host is not a public one",
	"pipeline/gap/rest-duplicate-resource.yaml":    "the rest_api checks past its schema (unique resource names, resolve targets, merge keys, auth origins)",
	"pipeline/gap/sql-credential-key.yaml":         "a credential-named key inside a free-form value",
	"transformation/gap/repo-url-unparseable.yaml": "a repo_url net/url cannot read",
	"workflow/gap/cron-backwards-range.yaml":       "a cron range whose start is after its end",
	"pipeline/gap/cron-backwards-range.yaml":       "a cron range whose start is after its end",
	"transformation/gap/cron-backwards-range.yaml": "a cron range whose start is after its end",
	"workflow/gap/description-bytes.yaml":          "a description over the limit in bytes but not in characters",
}

// The corpus pipelines and transformations the workflow files name.
var corpusPipelines = []Pipeline{
	{ID: "11111111-1111-4111-8111-000000000001", CustomerSlug: "acme", Name: "orders"},
	{ID: "11111111-1111-4111-8111-000000000002", CustomerSlug: "acme", Name: "customers"},
	{ID: "11111111-1111-4111-8111-000000000003", CustomerSlug: "acme", Name: "nyc-taxi-trips"},
}

var corpusTransformations = []Transformation{
	{ID: "22222222-2222-4222-8222-000000000001", CustomerSlug: "acme", Name: "nightly-marts"},
}

type corpusPipelineSource struct{}

func (corpusPipelineSource) GetPipeline(_ context.Context, id PipelineID) (*Pipeline, error) {
	for _, p := range corpusPipelines {
		if p.ID == id {
			return &p, nil
		}
	}
	return nil, ErrPipelineNotFound
}

func (corpusPipelineSource) GetPipelineByName(_ context.Context, _, name string) (*Pipeline, error) {
	for _, p := range corpusPipelines {
		if p.Name == name {
			return &p, nil
		}
	}
	return nil, ErrPipelineNotFound
}

func (corpusPipelineSource) ListPipelinesByCustomer(context.Context, string) ([]Pipeline, error) {
	return corpusPipelines, nil
}

type corpusTransformationSource struct{}

func (corpusTransformationSource) GetTransformation(_ context.Context, id TransformationID) (*Transformation, error) {
	for _, t := range corpusTransformations {
		if t.ID == id {
			return &t, nil
		}
	}
	return nil, ErrTransformationNotFound
}

func (corpusTransformationSource) ListTransformationsByCustomer(context.Context, string) ([]Transformation, error) {
	return corpusTransformations, nil
}

// validatorReason is what the workspace says of content as a kind file
// adopted or imported from git, "" when it takes it: the parse, then every
// check the mirror runs that needs no other row than the corpus targets.
func validatorReason(t *testing.T, kind DefinitionKind, content string) string {
	t.Helper()
	switch kind {
	case DefinitionPipeline:
		f, reason, err := parsePipelineFile(content)
		if err != nil {
			t.Fatal(err)
		}
		if reason != "" {
			return reason
		}
		p, err := pipelineFromFile("p1", f)
		if err != nil {
			return err.Error()
		}
		if err := validatePipelineSchedule(p.Schedule); err != nil {
			return err.Error()
		}
		if err := validatePipelineSourceConfig(p); err != nil {
			return err.Error()
		}
		if err := validateNewDatasetName(p.DatasetName, ""); err != nil {
			return err.Error()
		}
		return ""
	case DefinitionTransformation:
		f, reason, err := parseTransformationFile(content)
		if err != nil {
			t.Fatal(err)
		}
		if reason != "" {
			return reason
		}
		m := &TransformationMirror{Pipelines: corpusPipelineSource{}}
		if _, reason, err := m.fileRepoAndTrigger(context.Background(), f, "acme"); err != nil || reason != "" {
			if err != nil {
				t.Fatal(err)
			}
			return reason
		}
		if _, err := NormalizeSchemas(f.Schemas); err != nil {
			return err.Error()
		}
		return ""
	case DefinitionWorkflow:
		f, reason := parseWorkflowFile(content)
		if reason != "" {
			return reason
		}
		m := &WorkflowMirror{Pipelines: corpusPipelineSource{}, Transformations: corpusTransformationSource{}}
		keys, err := m.loadTargetKeys(context.Background(), "acme")
		if err != nil {
			t.Fatal(err)
		}
		_, reason, err = m.workflowFromFile(context.Background(), f, "w1", "w", "w", "acme", keys)
		if err != nil {
			t.Fatal(err)
		}
		return reason
	}
	t.Fatalf("no validator for %q", kind)
	return ""
}

// publishedSchemaReason is why the published schema of kind refuses content,
// as an editor would check it, or "".
func publishedSchemaReason(t *testing.T, kind DefinitionKind, content string) string {
	t.Helper()
	doc, reason := decodeDefinition(content)
	if reason != "" {
		return reason
	}
	raw, err := DefinitionSchemaJSON(kind)
	if err != nil {
		t.Fatal(err)
	}
	loc, err := newSchemaLocator(raw)
	if err != nil {
		t.Fatal(err)
	}
	if err := loc.resolved.Validate(doc); err != nil {
		return err.Error()
	}
	return ""
}

type corpusFile struct {
	name    string // the path under the corpus root
	kind    DefinitionKind
	verdict string // valid, invalid or gap
	content string
}

func readCorpus(t *testing.T, root string, strict bool) []corpusFile {
	t.Helper()
	var out []corpusFile
	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".yaml") {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		parts := strings.Split(filepath.ToSlash(rel), "/")
		if len(parts) != 3 {
			if strict {
				t.Errorf("%s: corpus files are <kind>/<valid|invalid|gap>/<name>.yaml", rel)
			}
			return nil
		}
		kind, ok := ParseDefinitionKind(parts[0])
		if !ok || !slices.Contains([]string{"valid", "invalid", "gap"}, parts[1]) {
			t.Errorf("%s: corpus files are <kind>/<valid|invalid|gap>/<name>.yaml", rel)
			return nil
		}
		content, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		out = append(out, corpusFile{name: filepath.ToSlash(rel), kind: kind, verdict: parts[1], content: string(content)})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestDefinitionSchemas_AgreeWithTheValidators: on every corpus file, the
// published schema and the workspace's validator give the same verdict,
// except the listed gaps, which only the validator refuses. The corpus holds
// hand-written and rendered files of each kind, a demo workspace's files with
// their hosts and ids replaced, and is extended below by the rendered
// credential-binding fixtures and the shared rest_api corpus.
//
// DEFINITION_CORPUS_DIR adds a directory laid out the same way (a copy of a
// workspace's real files, which stay out of the repository).
func TestDefinitionSchemas_AgreeWithTheValidators(t *testing.T) {
	files := readCorpus(t, filepath.Join("testdata", "definitions"), true)
	if extra := os.Getenv("DEFINITION_CORPUS_DIR"); extra != "" {
		files = append(files, readCorpus(t, extra, false)...)
	}
	seen := map[string]bool{}
	counts := map[DefinitionKind]map[string]int{}
	for _, f := range files {
		if counts[f.kind] == nil {
			counts[f.kind] = map[string]int{}
		}
		counts[f.kind][f.verdict]++
		t.Run(f.name, func(t *testing.T) {
			validator := validatorReason(t, f.kind, f.content)
			schema := publishedSchemaReason(t, f.kind, f.content)
			switch f.verdict {
			case "valid":
				if validator != "" || schema != "" {
					t.Errorf("want both to accept it; validator: %q; schema: %q", validator, schema)
				}
			case "invalid":
				if validator == "" || schema == "" {
					t.Errorf("want both to refuse it; validator: %q; schema: %q", validator, schema)
				}
			case "gap":
				seen[f.name] = true
				if _, ok := definitionSchemaGaps[f.name]; !ok {
					t.Errorf("a gap file must be listed in definitionSchemaGaps")
				}
				if validator == "" || schema != "" {
					t.Errorf("want only the validator to refuse it; validator: %q; schema: %q", validator, schema)
				}
			}
		})
	}
	for name := range definitionSchemaGaps {
		if !seen[name] {
			t.Errorf("definitionSchemaGaps lists %s, which the corpus does not have", name)
		}
	}
	for _, k := range DefinitionKinds {
		for _, v := range []string{"valid", "invalid"} {
			if counts[k][v] == 0 {
				t.Errorf("the corpus has no %s %s file", v, k)
			}
		}
	}
}

// The credential-binding fixture, which dlt-worker runs too, renders files
// the validator may refuse (it tests the binding, not the save): every one
// the validator takes, the published schema takes, and the other way round.
func TestDefinitionSchemas_AcceptTheBindingFixtures(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "credential_binding", "cases.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Name string `json:"name"`
		File string `json:"file"`
	}
	if err := json.Unmarshal(raw, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("no binding cases")
	}
	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			validator := validatorReason(t, DefinitionPipeline, c.File)
			schema := publishedSchemaReason(t, DefinitionPipeline, c.File)
			if (validator == "") != (schema == "") {
				t.Errorf("validator: %q; schema: %q", validator, schema)
			}
		})
	}
}

// The published pipeline schema carries the vendored rest_api schema whole:
// on the shared rest_api corpus it refuses what that schema refuses, and
// takes every config the validator takes. (A case can be invalid for a rule
// past the schema, or for its write disposition, which the file's own
// properties check.)
func TestDefinitionSchemas_CarryTheRestAPISchema(t *testing.T) {
	for _, dir := range []string{"valid", "invalid"} {
		paths, err := filepath.Glob(filepath.Join("testdata", "rest_api", dir, "*.json"))
		if err != nil || len(paths) == 0 {
			t.Fatalf("no rest_api %s cases (%v)", dir, err)
		}
		for _, path := range paths {
			t.Run(dir+"/"+filepath.Base(path), func(t *testing.T) {
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				var c struct {
					SourceConfig     json.RawMessage `json:"source_config"`
					WriteDisposition string          `json:"write_disposition"`
					MergeStrategy    string          `json:"merge_strategy"`
				}
				if err := json.Unmarshal(raw, &c); err != nil {
					t.Fatal(err)
				}
				var config any
				if err := json.Unmarshal(c.SourceConfig, &config); err != nil {
					t.Fatal(err)
				}
				file := map[string]any{"source_type": "rest_api", "source_config": config, "dataset_name": "raw", "enabled": true}
				if c.WriteDisposition != "" {
					file["write_disposition"] = c.WriteDisposition
				}
				if c.MergeStrategy != "" {
					file["merge_strategy"] = c.MergeStrategy
				}
				content, err := json.Marshal(file) // JSON is YAML
				if err != nil {
					t.Fatal(err)
				}
				published := publishedSchemaReason(t, DefinitionPipeline, string(content))
				vendored := validateRestAPISchema(config)
				if vendored != nil && published == "" {
					t.Errorf("the vendored schema refuses it and the published one takes it: %v", vendored)
				}
				validator := validatorReason(t, DefinitionPipeline, string(content))
				if validator == "" && published != "" {
					t.Errorf("the validator takes it and the published schema refuses it: %s", published)
				}
				if dir == "valid" && validator != "" {
					t.Errorf("a valid case the validator refuses: %s", validator)
				}
			})
		}
	}
}

// The schemas committed in schemas/ are the ones this code publishes, so a
// checkout (or a link to the repository) gives an editor the same check as
// the workspace serves. `make schemas` rewrites them.
func TestDefinitionSchemas_CommittedCopiesAreCurrent(t *testing.T) {
	update := os.Getenv("UPDATE_DEFINITION_SCHEMAS") == "1"
	for _, k := range DefinitionKinds {
		want, err := DefinitionSchemaJSON(k)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join("..", "schemas", k.SchemaFileName())
		if update {
			if err := os.WriteFile(path, want, 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		got, err := os.ReadFile(path)
		if err != nil || string(got) != string(want) {
			t.Errorf("%s is not the schema this code publishes (%v): run `make schemas`", path, err)
		}
	}
}

// gitBlobSHA is git's own id, which Gitea's tree reports: `git hash-object`.
func TestGitBlobSHA(t *testing.T) {
	if got := gitBlobSHA("hello\n"); got != "ce013625030ba8dba906f756967f9e9ca394464a" {
		t.Errorf("gitBlobSHA = %s", got)
	}
}
