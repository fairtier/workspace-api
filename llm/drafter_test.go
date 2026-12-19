package llm

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

// fakeCaller returns canned JSON and records the request; guards the
// AnthropicDrafter → Drafter/StructuredCaller refactor.
type fakeCaller struct {
	raw string
	got StructuredRequest
	err error
}

func (f *fakeCaller) Complete(_ context.Context, req StructuredRequest) (Result, error) {
	f.got = req
	if f.err != nil {
		return Result{}, f.err
	}
	return Result{JSON: json.RawMessage(f.raw)}, nil
}

func TestDrafter_DraftPipeline(t *testing.T) {
	caller := &fakeCaller{raw: `{
		"name": "Stripe", "source_type": "rest_api", "dataset_name": "stripe",
		"schedule": "0 3 * * *", "write_disposition": "append", "merge_strategy": "",
		"source_config": "{\"client\":{\"base_url\":\"https://api.stripe.com/v1/\",\"auth\":{\"type\":\"bearer\",\"token\":{\"$secret\":\"api_key\"}}},\"resources\":[\"charges\"]}",
		"notes": "Enter your Stripe secret key as api_key."
	}`}
	d := NewDrafter(caller, nil)

	draft, err := d.DraftPipeline(context.Background(), "load stripe")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if draft.Name != "Stripe" || draft.SourceType != "rest_api" || draft.Schedule != "0 3 * * *" {
		t.Fatalf("bad mapping: %+v", draft)
	}
	if string(draft.SourceConfig) != `{"client":{"base_url":"https://api.stripe.com/v1/","auth":{"type":"bearer","token":{"$secret":"api_key"}}},"resources":["charges"]}` {
		t.Fatalf("source config not passed through raw: %s", draft.SourceConfig)
	}
	if caller.got.Schema == nil || caller.got.System == "" || caller.got.Prompt != "load stripe" {
		t.Fatalf("request not populated: %+v", caller.got)
	}
}

func TestDrafter_DraftPipelineUnsupported(t *testing.T) {
	caller := &fakeCaller{raw: `{
		"name": "", "source_type": "unsupported", "dataset_name": "",
		"schedule": "", "write_disposition": "", "merge_strategy": "",
		"source_config": "",
		"notes": "Oracle is not reachable from this platform.",
		"unsupported_reason": "sql_database supports PostgreSQL only; there is no Oracle driver."
	}`}
	d := NewDrafter(caller, nil)

	draft, err := d.DraftPipeline(context.Background(), "extract from our Oracle DB")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if draft.SourceType != "unsupported" || draft.UnsupportedReason == "" {
		t.Fatalf("refusal not mapped: %+v", draft)
	}

	// The schema must actually offer the refusal path: "unsupported" in the
	// source_type enum and a required unsupported_reason — otherwise a closed
	// forced-choice schema shoehorns infeasible requests into the nearest
	// supported source.
	props := caller.got.Schema["properties"].(map[string]any)
	enum := props["source_type"].(map[string]any)["enum"].([]string)
	found := false
	for _, v := range enum {
		if v == "unsupported" {
			found = true
		}
	}
	if !found {
		t.Fatalf("source_type enum lacks the refusal value: %v", enum)
	}
	if _, ok := props["unsupported_reason"]; !ok {
		t.Fatal("schema lacks unsupported_reason")
	}
	required := caller.got.Schema["required"].([]string)
	reqFound := false
	for _, v := range required {
		if v == "unsupported_reason" {
			reqFound = true
		}
	}
	if !reqFound {
		t.Fatalf("unsupported_reason not required: %v", required)
	}
	if !strings.Contains(caller.got.System, "PostgreSQL ONLY") {
		t.Fatal("system prompt lost the capability envelope")
	}
}

func TestDrafter_DraftTransformation(t *testing.T) {
	caller := &fakeCaller{raw: `{
		"status": "ok", "name": "Revenue mart", "schedule": "", "dbt_selector": "tag:daily",
		"files": [
			{"path": "models/marts/revenue.sql", "content": "SELECT 1"},
			{"path": "models/marts/schema.yml", "content": "version: 2"}
		],
		"notes": "assumes stripe source"
	}`}
	d := NewDrafter(caller, nil)

	draft, err := d.DraftTransformation(context.Background(), "revenue mart", "Warehouse schema:\n- stripe.charges (amount BIGINT)")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if draft.Name != "Revenue mart" || draft.DBTSelector != "tag:daily" || len(draft.Files) != 2 {
		t.Fatalf("bad mapping: %+v", draft)
	}
	if draft.Files[0].Path != "models/marts/revenue.sql" || draft.Files[0].Content != "SELECT 1" {
		t.Fatalf("bad file mapping: %+v", draft.Files[0])
	}
	// The schema context must ground the prompt.
	if !strings.Contains(caller.got.Prompt, "stripe.charges") {
		t.Fatalf("schema context missing from prompt: %s", caller.got.Prompt)
	}
}

func TestDrafter_DraftRillDashboard(t *testing.T) {
	caller := &fakeCaller{raw: `{
		"status": "ok",
		"files": [{"path": "metrics/revenue.yaml", "content": "type: metrics_view"}],
		"notes": "ok"
	}`}
	d := NewDrafter(caller, nil)

	draft, err := d.DraftRillDashboard(context.Background(), "revenue dashboard", []string{"models/orders.sql"}, "Warehouse schema:\n- marts.orders (amount DOUBLE)")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(draft.Files) != 1 || draft.Files[0].Path != "metrics/revenue.yaml" {
		t.Fatalf("bad mapping: %+v", draft)
	}
	// Existing paths and the schema context must reach the model in the user
	// prompt.
	if !strings.Contains(caller.got.Prompt, "models/orders.sql") {
		t.Fatalf("existing paths missing from prompt: %s", caller.got.Prompt)
	}
	if !strings.Contains(caller.got.Prompt, "marts.orders") {
		t.Fatalf("schema context missing from prompt: %s", caller.got.Prompt)
	}
}

func TestDrafter_DraftTransformationUnsupported(t *testing.T) {
	caller := &fakeCaller{raw: `{
		"status": "unsupported", "name": "", "schedule": "", "dbt_selector": "",
		"files": [],
		"notes": "Ingest Salesforce with a pipeline first.",
		"unsupported_reason": "No ingested table holds Salesforce data; dbt only reads the warehouse."
	}`}
	d := NewDrafter(caller, nil)

	draft, err := d.DraftTransformation(context.Background(), "churn by account from Salesforce", "Warehouse schema:\n- taxi.trips (fare DOUBLE)")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if draft.UnsupportedReason == "" {
		t.Fatalf("refusal not mapped: %+v", draft)
	}
	if len(draft.Files) != 0 || draft.Name != "" {
		t.Fatalf("refusal must carry no draft payload: %+v", draft)
	}

	// The schema must actually offer the refusal path — a closed forced-choice
	// schema makes "no" unrepresentable, which is how a drafter ends up
	// building on the nearest listed table and flagging it in notes.
	assertRefusalSchema(t, caller.got.Schema)
	if !strings.Contains(caller.got.System, "dbt-oss v2") {
		t.Fatal("system prompt lost the dbt capability envelope")
	}
}

func TestDrafter_DraftRillDashboardUnsupported(t *testing.T) {
	caller := &fakeCaller{raw: `{
		"status": "unsupported", "files": [],
		"notes": "Rill on this workspace reads only the attached warehouse.",
		"unsupported_reason": "The box has no ClickHouse connector and no credentials for one."
	}`}
	d := NewDrafter(caller, nil)

	draft, err := d.DraftRillDashboard(context.Background(), "dashboard over our ClickHouse cluster", nil, "Warehouse schema:\n- marts.orders (amount DOUBLE)")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if draft.UnsupportedReason == "" {
		t.Fatalf("refusal not mapped: %+v", draft)
	}
	if len(draft.Files) != 0 {
		t.Fatalf("refusal must carry no files: %+v", draft)
	}

	assertRefusalSchema(t, caller.got.Schema)
	if !strings.Contains(caller.got.System, "no external connectors") {
		t.Fatal("system prompt lost the Rill capability envelope")
	}
}

// assertRefusalSchema checks that a draft schema forces the model to choose
// between drafting and refusing, and to give a reason when it refuses.
func assertRefusalSchema(t *testing.T, schema map[string]any) {
	t.Helper()
	props, ok := schema["properties"].(map[string]any)
	if !ok {
		t.Fatal("schema has no properties")
	}
	status, ok := props["status"].(map[string]any)
	if !ok {
		t.Fatal("schema lacks a status field")
	}
	enum, ok := status["enum"].([]string)
	if !ok {
		t.Fatalf("status has no enum: %v", status)
	}
	found := false
	for _, v := range enum {
		if v == "unsupported" {
			found = true
		}
	}
	if !found {
		t.Fatalf("status enum lacks the refusal value: %v", enum)
	}
	if _, ok := props["unsupported_reason"]; !ok {
		t.Fatal("schema lacks unsupported_reason")
	}
	required, ok := schema["required"].([]string)
	if !ok {
		t.Fatal("schema has no required list")
	}
	for _, want := range []string{"status", "unsupported_reason"} {
		reqFound := false
		for _, v := range required {
			if v == want {
				reqFound = true
			}
		}
		if !reqFound {
			t.Fatalf("%s not required: %v", want, required)
		}
	}
}

func TestDrafter_DraftOffContractStatus(t *testing.T) {
	t.Run("unknown status", func(t *testing.T) {
		d := NewDrafter(&fakeCaller{raw: `{"status": "maybe", "files": [], "notes": ""}`}, nil)
		if _, err := d.DraftRillDashboard(context.Background(), "p", nil, ""); err == nil ||
			!strings.Contains(err.Error(), "parse model output") {
			t.Fatalf("want parse error, got %v", err)
		}
	})

	t.Run("refusal without a reason", func(t *testing.T) {
		d := NewDrafter(&fakeCaller{raw: `{"status": "unsupported", "files": [], "notes": "no", "unsupported_reason": ""}`}, nil)
		if _, err := d.DraftTransformation(context.Background(), "p", ""); err == nil ||
			!strings.Contains(err.Error(), "parse model output") {
			t.Fatalf("want parse error, got %v", err)
		}
	})

	t.Run("ok without files", func(t *testing.T) {
		d := NewDrafter(&fakeCaller{raw: `{"status": "ok", "files": [], "notes": "here you go"}`}, nil)
		if _, err := d.DraftRillDashboard(context.Background(), "p", nil, ""); err == nil ||
			!strings.Contains(err.Error(), "parse model output") {
			t.Fatalf("want parse error, got %v", err)
		}
	})
}

func TestDraftPromptsRefuseRatherThanApproximate(t *testing.T) {
	// The rule the grounded drafters exist to enforce: a subject no listed
	// table holds is a refusal, not an invitation to build on the closest one.
	for name, prompt := range map[string]string{
		"transformation": transformationDraftSystemPrompt,
		"rill":           rillDraftSystemPrompt,
	} {
		if strings.Contains(prompt, "build on the closest listed tables") {
			t.Fatalf("%s prompt still tells the model to approximate", name)
		}
		if !strings.Contains(prompt, `"unsupported"`) {
			t.Fatalf("%s prompt never mentions the refusal status", name)
		}
	}
}

func TestDrafter_BadJSON(t *testing.T) {
	d := NewDrafter(&fakeCaller{raw: `not json`}, nil)
	if _, err := d.DraftTransformation(context.Background(), "p", ""); err == nil || !strings.Contains(err.Error(), "parse model output") {
		t.Fatalf("want parse error, got %v", err)
	}
}

// TestDrafter_DraftPipelineGDrive pins the cross-layer agreement for the Drive
// path: what the drafter is told to emit for a gdrive source must be what
// ValidateSourceConfig accepts. The prompt naming the capability and the
// validator's allowlist live in different packages and have drifted before.
//
// The example is a csv/Sheet rather than the PDF it used to be, and that is the
// whole point: the worker LOADs exactly one extension per pipeline, and DuckDB
// does not autoload a *community* extension's functions (verified against
// duckdb 1.5.5: read_pdf with only gdrive loaded is "Table Function with name
// read_pdf does not exist"). So a gdrive source reaches the built-in readers
// and nothing else, and a drafted read_pdf('gdrive://…') would pass every
// validator here and then fail on the box.
func TestDrafter_DraftPipelineGDrive(t *testing.T) {
	caller := &fakeCaller{raw: `{
		"name": "Drive invoices", "source_type": "duckdb", "dataset_name": "invoices",
		"schedule": "0 6 * * *", "write_disposition": "append", "merge_strategy": "",
		"source_config": "{\"extension\":\"gdrive\",\"tables\":[{\"name\":\"invoices\",\"query\":\"SELECT * FROM read_csv('gdrive://id:1a2b3c')\"}]}",
		"notes": "Connect Google to supply the refresh token."
	}`}
	d := NewDrafter(caller, nil)

	draft, err := d.DraftPipeline(context.Background(), "load the monthly invoice exports from my Google Drive")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if draft.SourceType != "duckdb" {
		t.Fatalf("source type = %q, want duckdb", draft.SourceType)
	}
	if err := workspace.ValidateSourceConfig(draft.SourceType, draft.SourceConfig); err != nil {
		t.Fatalf("drafted gdrive config rejected by the validator: %v", err)
	}
}

// TestPipelineDraftPromptAdvertisesGDrive guards the gap that made the Drive
// path unreachable: the schema's source_config description named gdrive, but
// the capability list the model reads to CHOOSE a source type did not, so a
// Drive request could be routed to unsupported or file_upload instead.
func TestPipelineDraftPromptAdvertisesGDrive(t *testing.T) {
	sourceType, ok := pipelineDraftSchema["properties"].(map[string]any)["source_type"].(map[string]any)
	if !ok {
		t.Fatal("source_type property missing from pipelineDraftSchema")
	}
	sourceConfig, ok := pipelineDraftSchema["properties"].(map[string]any)["source_config"].(map[string]any)
	if !ok {
		t.Fatal("source_config property missing from pipelineDraftSchema")
	}
	for _, tc := range []struct{ name, text string }{
		{"system prompt capability list", pipelineDraftSystemPrompt},
		{"source_type description", sourceType["description"].(string)},
	} {
		if !strings.Contains(tc.text, "gdrive") {
			t.Errorf("%s does not mention the gdrive extension", tc.name)
		}
		if !strings.Contains(tc.text, "Google Drive") {
			t.Errorf("%s does not mention Google Drive", tc.name)
		}
	}
	// A Drive document read by a function DuckDB does not have built in needs
	// that function's extension loaded beside gdrive — community extensions do
	// not autoload. Teaching the single-extension form instead is a draft that
	// validates, saves, and then fails on the box with "Table Function with
	// name read_pdf does not exist", which is exactly what happened.
	for _, tc := range []struct{ name, text string }{
		{"system prompt capability list", pipelineDraftSystemPrompt},
		{"source_config description", sourceConfig["description"].(string)},
	} {
		if !strings.Contains(tc.text, "extensions") || !strings.Contains(tc.text, `["gdrive"`) {
			t.Errorf("%s does not teach the extensions pairing a Drive document needs", tc.name)
		}
		if !strings.Contains(tc.text, "gdrive://id:") {
			t.Errorf("%s does not teach id addressing, the only form drive.file can resolve", tc.name)
		}
	}
}

// The rest_api example in the draft schema is what the model copies; it has
// to be a config the save accepts, $secret references and all.
func TestRestAPIDraftExampleValidates(t *testing.T) {
	if err := workspace.ValidateSourceConfig("rest_api", json.RawMessage(restAPIDraftExample)); err != nil {
		t.Fatalf("the drafter's rest_api example is refused by the validator: %v", err)
	}
	desc := pipelineDraftSchema["properties"].(map[string]any)["source_config"].(map[string]any)["description"].(string)
	if !strings.Contains(desc, restAPIDraftExample) {
		t.Error("the source_config description does not carry the validated example")
	}
}

// TestPipelineDraftPromptTeachesSecretReferences guards the rest_api rule a
// draft is most likely to break: a credential is a {"$secret": "<name>"}
// reference, required on every auth secret field and on secret-named headers
// and params — and never a value or a {placeholder}.
func TestPipelineDraftPromptTeachesSecretReferences(t *testing.T) {
	for _, want := range []string{
		`{"$secret": "<name>"}`,
		`"token"`, `"api_key"`, `"password"`, `"client_secret"`,
		`"authorization"`, `"key"`, `"secret"`,
		"single_page", "resource_defaults", "insert-only",
		"notes",
	} {
		if !strings.Contains(pipelineDraftSystemPrompt, want) {
			t.Errorf("system prompt does not mention %s", want)
		}
	}
	if strings.Contains(pipelineDraftSystemPrompt, `"auto"`) && !strings.Contains(pipelineDraftSystemPrompt, `Never "auto"`) {
		t.Error("system prompt offers the auto paginator")
	}
}
