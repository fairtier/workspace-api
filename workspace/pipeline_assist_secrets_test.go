package workspace_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

// draftWith runs DraftPipeline with a drafter that returns draft for prompt.
func draftWith(t *testing.T, prompt string, draft *workspace.PipelineDraft) *workspace.PipelineDraft {
	t.Helper()
	svc := &workspace.PipelineAssistService{
		Workspaces: acmeReader(),
		Drafter: &mockDrafter{fn: func(context.Context, string) (*workspace.PipelineDraft, error) {
			return draft, nil
		}},
	}
	got, err := svc.DraftPipeline(context.Background(), "u1", prompt)
	if err != nil {
		t.Fatalf("DraftPipeline: %v", err)
	}
	return got
}

// assertNoValue fails when value appears anywhere in the draft.
func assertNoValue(t *testing.T, d *workspace.PipelineDraft, value string) {
	t.Helper()
	all := strings.Join([]string{d.Name, d.DatasetName, d.Schedule, d.Notes, d.UnsupportedReason, string(d.SourceConfig)}, "\n")
	if strings.Contains(all, value) {
		t.Errorf("the draft carries the credential value:\n%s", all)
	}
}

func TestDraftPipeline_NeverCarriesACredential(t *testing.T) {
	const pasted = "sk_live_51HcQ7aZxR9pT2"

	t.Run("a pasted token copied into a forced position becomes a reference", func(t *testing.T) {
		d := draftWith(t, "Load charges from https://api.example.com with bearer token "+pasted, &workspace.PipelineDraft{
			Name: "Charges", SourceType: "rest_api", DatasetName: "charges",
			SourceConfig: json.RawMessage(`{"client":{"base_url":"https://api.example.com/","auth":{"type":"bearer","token":"` + pasted + `"},"paginator":{"type":"single_page"}},"resources":["charges"]}`),
			Notes:        "Uses your token " + pasted + " as bearer auth.",
		})
		assertNoValue(t, d, pasted)
		if !strings.Contains(string(d.SourceConfig), `"token":{"$secret":"token"}`) {
			t.Errorf("config = %s, want the token as a reference", d.SourceConfig)
		}
		if !strings.Contains(d.Notes, "Enter them in the credentials field as: token.") {
			t.Errorf("notes do not name the secret to enter: %q", d.Notes)
		}
		if strings.Contains(d.Notes, "does not pass validation") {
			t.Errorf("the rewritten draft should validate: %q", d.Notes)
		}
	})

	t.Run("sensitive headers and params, invented or not, become references", func(t *testing.T) {
		d := draftWith(t, "load orders", &workspace.PipelineDraft{
			Name: "Orders", SourceType: "rest_api", DatasetName: "orders",
			SourceConfig: json.RawMessage(`{"client":{"base_url":"https://api.example.com/","headers":{"X-API-Key":"YOUR_API_KEY","Accept":"application/json"},"paginator":{"type":"single_page"}},` +
				`"resources":[{"name":"orders","endpoint":{"path":"orders","params":{"access_token":"abc123def456","limit":50}}}]}`),
		})
		cfg := string(d.SourceConfig)
		for _, want := range []string{`"X-API-Key":{"$secret":"x_api_key"}`, `"access_token":{"$secret":"access_token"}`, `"Accept":"application/json"`, `"limit":50`} {
			if !strings.Contains(cfg, want) {
				t.Errorf("config = %s, want %s", cfg, want)
			}
		}
		assertNoValue(t, d, "YOUR_API_KEY")
		assertNoValue(t, d, "abc123def456")
		if !strings.Contains(d.Notes, "x_api_key, access_token") {
			t.Errorf("notes = %q, want both secrets named", d.Notes)
		}
	})

	t.Run("a pasted token in a URL or another field is cut out", func(t *testing.T) {
		d := draftWith(t, "my api key: "+pasted+", load https://api.example.com/v1/users", &workspace.PipelineDraft{
			Name: "Users", SourceType: "rest_api", DatasetName: "users",
			SourceConfig: json.RawMessage(`{"client":{"base_url":"https://api.example.com/v1/?appid=` + pasted + `","headers":{"X-Client":"` + pasted + `"},"paginator":{"type":"single_page"}},"resources":["users"]}`),
		})
		assertNoValue(t, d, pasted)
		cfg := string(d.SourceConfig)
		if !strings.Contains(cfg, `"X-Client":{"$secret":"x_client"}`) {
			t.Errorf("config = %s, want the header value as a reference", cfg)
		}
		if !strings.Contains(d.Notes, "A credential was removed from client.base_url") {
			t.Errorf("notes = %q, want the cut field named", d.Notes)
		}
	})

	t.Run("a literal copied elsewhere is cut too", func(t *testing.T) {
		const lit = "hunter2hunter2"
		d := draftWith(t, "load stuff", &workspace.PipelineDraft{
			Name: "Stuff", SourceType: "rest_api", DatasetName: "stuff",
			SourceConfig: json.RawMessage(`{"client":{"base_url":"https://api.example.com/","auth":{"type":"http_basic","username":"me","password":"` + lit + `"},"paginator":{"type":"single_page"}},"resources":["stuff"]}`),
			Notes:        "Password " + lit + " is used.",
		})
		assertNoValue(t, d, lit)
		if !strings.Contains(string(d.SourceConfig), `"password":{"$secret":"password"}`) {
			t.Errorf("config = %s", d.SourceConfig)
		}
	})

	t.Run("a name the model already used is not reused for another value", func(t *testing.T) {
		d := draftWith(t, "load a and b", &workspace.PipelineDraft{
			Name: "AB", SourceType: "rest_api", DatasetName: "ab",
			SourceConfig: json.RawMessage(`{"client":{"base_url":"https://api.example.com/","auth":{"type":"bearer","token":{"$secret":"token"}},"paginator":{"type":"single_page"}},` +
				`"resources":[{"name":"b","endpoint":{"path":"b","auth":{"type":"bearer","token":"other-literal-1"}}}]}`),
		})
		if !strings.Contains(string(d.SourceConfig), `{"$secret":"token_2"}`) {
			t.Errorf("config = %s, want the literal under token_2", d.SourceConfig)
		}
	})

	t.Run("other source types: a pasted credential is cut, never referenced", func(t *testing.T) {
		d := draftWith(t, "postgres password=Pa55word!x", &workspace.PipelineDraft{
			Name: "DB", SourceType: "sql_database", DatasetName: "db",
			SourceConfig: json.RawMessage(`{"table_names":["Pa55word!x"]}`),
			Notes:        "Enter Pa55word!x as the password.",
		})
		assertNoValue(t, d, "Pa55word!x")
		if strings.Contains(string(d.SourceConfig), "$secret") {
			t.Errorf("config = %s, want no reference for a non-rest_api source", d.SourceConfig)
		}
		if !strings.Contains(d.Notes, "enter it in the credentials field instead") {
			t.Errorf("notes = %q, want the credentials field named", d.Notes)
		}
	})

	t.Run("a refusal does not echo the credential", func(t *testing.T) {
		d := draftWith(t, "token: "+pasted+" for my mainframe", &workspace.PipelineDraft{
			SourceType: "unsupported", UnsupportedReason: "No connector for this mainframe (token " + pasted + ").",
		})
		assertNoValue(t, d, pasted)
	})

	t.Run("a number in a credential field becomes a reference", func(t *testing.T) {
		d := draftWith(t, "api key: 12345678", &workspace.PipelineDraft{
			Name: "N", SourceType: "rest_api", DatasetName: "n",
			SourceConfig: json.RawMessage(`{"client":{"base_url":"https://api.example.com/","auth":{"type":"bearer","token":12345678},"headers":{"X-Id":12345678},"paginator":{"type":"single_page"}},"resources":["n"]}`),
		})
		assertNoValue(t, d, "12345678")
		if !strings.Contains(string(d.SourceConfig), `"token":{"$secret":"token"}`) {
			t.Errorf("config = %s", d.SourceConfig)
		}
	})

	t.Run("a short literal is cut from the notes too", func(t *testing.T) {
		d := draftWith(t, "load it", &workspace.PipelineDraft{
			Name: "S", SourceType: "rest_api", DatasetName: "s",
			SourceConfig: json.RawMessage(`{"client":{"base_url":"https://api.example.com/","auth":{"type":"bearer","token":"abc12"},"paginator":{"type":"single_page"}},"resources":["s"]}`),
			Notes:        "Token abc12 used.",
		})
		assertNoValue(t, d, "abc12")
	})

	t.Run("a short literal is cut from the notes as a whole word only", func(t *testing.T) {
		d := draftWith(t, "load it", &workspace.PipelineDraft{
			Name: "T", SourceType: "rest_api", DatasetName: "t",
			SourceConfig: json.RawMessage(`{"client":{"base_url":"https://api.example.com/","auth":{"type":"bearer","token":"test"},"paginator":{"type":"single_page"}},"resources":["t"]}`),
			Notes:        "Loads the latest test runs.",
		})
		if !strings.HasPrefix(d.Notes, "Loads the latest [credential removed] runs.") {
			t.Errorf("notes = %q", d.Notes)
		}
	})

	t.Run("an Authorization header reference says it holds the whole value", func(t *testing.T) {
		d := draftWith(t, "load it", &workspace.PipelineDraft{
			Name: "A", SourceType: "rest_api", DatasetName: "a",
			SourceConfig: json.RawMessage(`{"client":{"base_url":"https://api.example.com/","headers":{"Authorization":"Bearer zz9zz9zz9"},"paginator":{"type":"single_page"}},"resources":["a"]}`),
		})
		if !strings.Contains(d.Notes, "authorization is the whole header value") {
			t.Errorf("notes = %q", d.Notes)
		}
	})

	t.Run("identifiers next to credential words are not taken for credentials", func(t *testing.T) {
		cfg := `{"client":{"base_url":"https://api.example.com/","paginator":{"type":"cursor","cursor_path":"next_page_token","cursor_param":"page_token"}},` +
			`"resources":[{"name":"orders","endpoint":{"path":"orders","params":{"order_by":"updated_at"}}}]}`
		d := draftWith(t, "load https://api.example.com/orders?sort_key=updated_at, next page token: next_page_token", &workspace.PipelineDraft{
			Name: "Orders", SourceType: "rest_api", DatasetName: "orders", SourceConfig: json.RawMessage(cfg),
		})
		if string(d.SourceConfig) != cfg || strings.Contains(d.Notes, "credential") {
			t.Errorf("draft changed: %s / %q", d.SourceConfig, d.Notes)
		}
	})

	t.Run("a clean draft is left as written", func(t *testing.T) {
		cfg := `{"client":{"base_url":"https://api.example.com/","auth":{"type":"bearer","token":{"$secret":"token"}},"paginator":{"type":"single_page"}},"resources":["charges"]}`
		d := draftWith(t, "load charges, the password authentication is handled by a token", &workspace.PipelineDraft{
			Name: "Charges", SourceType: "rest_api", DatasetName: "charges",
			SourceConfig: json.RawMessage(cfg), Notes: "Enter token.",
		})
		if string(d.SourceConfig) != cfg || d.Notes != "Enter token." {
			t.Errorf("clean draft changed: %s / %q", d.SourceConfig, d.Notes)
		}
	})
}

func TestDraftPipeline_CutsCredentialKeysOfOtherSourceTypes(t *testing.T) {
	d := draftWith(t, "load users from my postgres", &workspace.PipelineDraft{
		Name: "DB", SourceType: "sql_database", DatasetName: "db",
		SourceConfig: json.RawMessage(`{"tables_config":[{"name":"users","incremental":{"cursor_path":"id"},"access_token":"made-up"}],"password":"invented1"}`),
	})
	cfg := string(d.SourceConfig)
	if strings.Contains(cfg, "made-up") || strings.Contains(cfg, "invented1") || strings.Contains(cfg, "password") || strings.Contains(cfg, "access_token") {
		t.Errorf("config = %s, want the credential keys cut", cfg)
	}
	if !strings.Contains(cfg, `"incremental":{"cursor_path":"id"}`) {
		t.Errorf("config = %s, want incremental kept", cfg)
	}
	if !strings.Contains(d.Notes, "password, tables_config[0].access_token") || !strings.Contains(d.Notes, "credentials field") {
		t.Errorf("notes = %q, want the cut keys named", d.Notes)
	}
	if strings.Contains(d.Notes, "does not pass validation") {
		t.Errorf("the cut draft should validate: %q", d.Notes)
	}
}
