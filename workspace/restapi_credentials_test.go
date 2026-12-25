package workspace

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

const (
	credCfgAPIKey = `{"client":{"base_url":"https://api.example.com/v1/","auth":{"type":"api_key","name":"X-API-Key","location":"header","api_key":{"$secret":"api_key"}}},"resources":["orders"]}`
	credCfgTwo    = `{"client":{"base_url":"https://api.example.com/v1/","auth":{"type":"api_key","name":"X-API-Key","location":"header","api_key":{"$secret":"api_key"}},"headers":{"X-Tenant-Token":{"$secret":"tenant"}}},"resources":["orders"]}`
	credCfgMoved  = `{"client":{"base_url":"https://other.example.net/","auth":{"type":"api_key","name":"X-API-Key","location":"header","api_key":{"$secret":"api_key"}}},"resources":["orders"]}`
	credCfgNone   = `{"client":{"base_url":"https://api.example.com/v1/"},"resources":["orders"]}`
	credCfgOAuth  = `{"client":{"base_url":"https://api.example.com/","auth":{"type":"oauth2_client_credentials","access_token_url":"https://AUTH.example.com:443/token","client_id":"id","client_secret":{"$secret":"cs"}}},"resources":["orders"]}`
	credStoredOne = `{"secrets":{"api_key":"old-key","stale":"x"},"origins":["https://api.example.com"]}`
)

func decodeCreds(t *testing.T, raw json.RawMessage) restAPICredentials {
	t.Helper()
	var c restAPICredentials
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatalf("stored credentials %s: %v", raw, err)
	}
	return c
}

func credErrField(t *testing.T, err error) string {
	t.Helper()
	var invalid *ErrInvalidSourceCredentials
	if !errors.As(err, &invalid) {
		t.Fatalf("error = %v, want *ErrInvalidSourceCredentials", err)
	}
	return invalid.Field
}

func TestRestAPICredentialsSave(t *testing.T) {
	t.Run("new pipeline: secrets stored with the config's origin", func(t *testing.T) {
		out, err := resolveSourceCredentials(credentialRequest{
			sourceType: "rest_api", config: json.RawMessage(credCfgAPIKey),
			entered: json.RawMessage(`{"secrets":{"api_key":"k1"}}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		c := decodeCreds(t, out)
		if c.Secrets["api_key"] != "k1" || len(c.Origins) != 1 || c.Origins[0] != "https://api.example.com" {
			t.Fatalf("stored = %s", out)
		}
	})

	t.Run("new pipeline: a referenced secret without a value is named", func(t *testing.T) {
		_, err := resolveSourceCredentials(credentialRequest{sourceType: "rest_api", config: json.RawMessage(credCfgAPIKey)})
		if f := credErrField(t, err); f != "secrets.api_key" {
			t.Fatalf("field = %q", f)
		}
	})

	t.Run("update merges per name and prunes what the config dropped", func(t *testing.T) {
		out, err := resolveSourceCredentials(credentialRequest{
			sourceType: "rest_api", config: json.RawMessage(credCfgTwo),
			entered: json.RawMessage(`{"secrets":{"tenant":"t1"}}`),
			stored:  json.RawMessage(credStoredOne), existing: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		c := decodeCreds(t, out)
		if c.Secrets["api_key"] != "old-key" || c.Secrets["tenant"] != "t1" {
			t.Errorf("merge lost a value: %s", out)
		}
		if _, ok := c.Secrets["stale"]; ok {
			t.Errorf("unreferenced secret kept: %s", out)
		}
	})

	t.Run("update with nothing entered keeps the stored values", func(t *testing.T) {
		out, err := resolveSourceCredentials(credentialRequest{
			sourceType: "rest_api", config: json.RawMessage(credCfgAPIKey),
			stored: json.RawMessage(credStoredOne), existing: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if c := decodeCreds(t, out); c.Secrets["api_key"] != "old-key" {
			t.Fatalf("stored = %s", out)
		}
	})

	t.Run("a config with no references stores nothing", func(t *testing.T) {
		out, err := resolveSourceCredentials(credentialRequest{
			sourceType: "rest_api", config: json.RawMessage(credCfgNone),
			stored: json.RawMessage(credStoredOne), existing: true,
		})
		if err != nil || out != nil {
			t.Fatalf("out = %s, err = %v", out, err)
		}
	})

	t.Run("origin change without re-entry is refused", func(t *testing.T) {
		_, err := resolveSourceCredentials(credentialRequest{
			sourceType: "rest_api", config: json.RawMessage(credCfgMoved),
			stored: json.RawMessage(credStoredOne), existing: true,
		})
		if f := credErrField(t, err); f != "secrets.api_key" {
			t.Fatalf("field = %q", f)
		}
		for _, want := range []string{"https://api.example.com", "https://other.example.net"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("message %q does not name %s", err, want)
			}
		}
		if strings.Contains(err.Error(), "old-key") {
			t.Errorf("message echoes a secret: %v", err)
		}
	})

	t.Run("origin change with every secret re-entered records the new origin", func(t *testing.T) {
		out, err := resolveSourceCredentials(credentialRequest{
			sourceType: "rest_api", config: json.RawMessage(credCfgMoved),
			entered: json.RawMessage(`{"secrets":{"api_key":"new-key"}}`),
			stored:  json.RawMessage(credStoredOne), existing: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		c := decodeCreds(t, out)
		if c.Secrets["api_key"] != "new-key" || len(c.Origins) != 1 || c.Origins[0] != "https://other.example.net" {
			t.Fatalf("stored = %s", out)
		}
	})

	t.Run("a path change on the same origin needs no re-entry", func(t *testing.T) {
		cfg := strings.Replace(credCfgAPIKey, "https://api.example.com/v1/", "https://API.example.com:443/v2/", 1)
		if _, err := resolveSourceCredentials(credentialRequest{
			sourceType: "rest_api", config: json.RawMessage(cfg),
			stored: json.RawMessage(credStoredOne), existing: true,
		}); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("the OAuth token URL is one of the origins", func(t *testing.T) {
		out, err := resolveSourceCredentials(credentialRequest{
			sourceType: "rest_api", config: json.RawMessage(credCfgOAuth),
			entered: json.RawMessage(`{"secrets":{"cs":"s"}}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		c := decodeCreds(t, out)
		if strings.Join(c.Origins, ",") != "https://api.example.com,https://auth.example.com" {
			t.Fatalf("origins = %v", c.Origins)
		}
	})

	t.Run("an endpoint's own OAuth token URL adds no origin", func(t *testing.T) {
		// It must be on an origin already in the set (checked with the
		// config), so the set stays base_url's and client.auth's token URL's.
		cfg := `{"client":{"base_url":"https://api.example.com/"},"resources":[{"name":"o","endpoint":{"path":"o",` +
			`"auth":{"type":"oauth2_client_credentials","access_token_url":"https://api.example.com/token","client_id":"id","client_secret":{"$secret":"cs"}}}}]}`
		out, err := resolveSourceCredentials(credentialRequest{
			sourceType: "rest_api", config: json.RawMessage(cfg),
			entered: json.RawMessage(`{"secrets":{"cs":"s"}}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		if c := decodeCreds(t, out); strings.Join(c.Origins, ",") != "https://api.example.com" {
			t.Fatalf("origins = %v", c.Origins)
		}
	})

	t.Run("a clear of a config that still references secrets is refused", func(t *testing.T) {
		_, err := resolveSourceCredentials(credentialRequest{
			sourceType: "rest_api", config: json.RawMessage(credCfgAPIKey), existing: true,
		})
		if f := credErrField(t, err); f != "secrets.api_key" {
			t.Fatalf("field = %q", f)
		}
	})

	t.Run("unreadable stored credentials are kept when nothing is entered", func(t *testing.T) {
		external := json.RawMessage(`{"secrets":{"api_key":"in-db-but-stale"}}`)
		out, err := resolveSourceCredentials(credentialRequest{
			sourceType: "rest_api", config: json.RawMessage(credCfgMoved),
			stored: external, existing: true, storedUnknown: true,
		})
		if err != nil || string(out) != string(external) {
			t.Fatalf("out = %s, err = %v", out, err)
		}
	})

	t.Run("unreadable stored credentials are not merged into entered ones", func(t *testing.T) {
		_, err := resolveSourceCredentials(credentialRequest{
			sourceType: "rest_api", config: json.RawMessage(credCfgTwo),
			entered: json.RawMessage(`{"secrets":{"tenant":"t1"}}`),
			stored:  json.RawMessage(credStoredOne), existing: true, storedUnknown: true,
		})
		if f := credErrField(t, err); f != "secrets.api_key" {
			t.Fatalf("field = %q", f)
		}
	})

	t.Run("old stored credentials hold nothing a reference can use", func(t *testing.T) {
		_, err := resolveSourceCredentials(credentialRequest{
			sourceType: "rest_api", config: json.RawMessage(credCfgAPIKey),
			stored: json.RawMessage(`{"api_key":"legacy"}`), existing: true,
		})
		if f := credErrField(t, err); f != "secrets.api_key" {
			t.Fatalf("field = %q", f)
		}
	})
}

func TestRestAPICredentialsRequestShape(t *testing.T) {
	tests := []struct {
		name, entered, field, msg string
	}{
		{"client-sent origins", `{"secrets":{"api_key":"k"},"origins":["https://evil.example"]}`, "origins", "recorded by the server"},
		{"old api_key", `{"api_key":"k"}`, "api_key", `credentials must be {"secrets"`},
		{"old auth", `{"auth":{"type":"bearer"}}`, "auth", `credentials must be {"secrets"`},
		{"old headers", `{"headers":{"Authorization":"x"}}`, "headers", `credentials must be {"secrets"`},
		{"unknown key", `{"secret":{"api_key":"k"}}`, "secret", `credentials must be {"secrets"`},
		{"connection-backed value", `{"secrets":{"api_key":{"connection_id":"c1"}}}`, "secrets.api_key", "connection-backed secrets are not supported yet"},
		{"number value", `{"secrets":{"api_key":42}}`, "secrets.api_key", "must be a string"},
		{"empty value", `{"secrets":{"api_key":""}}`, "secrets.api_key", "is empty"},
		{"bad name", `{"secrets":{"api key":"k"}}`, "secrets.api key", "secret name"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := resolveSourceCredentials(credentialRequest{
				sourceType: "rest_api", config: json.RawMessage(credCfgAPIKey), entered: json.RawMessage(tt.entered),
			})
			if f := credErrField(t, err); f != tt.field {
				t.Errorf("field = %q, want %q", f, tt.field)
			}
			if !strings.Contains(err.Error(), tt.msg) {
				t.Errorf("msg = %q, want %q", err, tt.msg)
			}
		})
	}
}

// The other source types keep their behaviour through the shared function:
// an update without credentials keeps the stored ones unvalidated, a create
// or a test validates what it ends up with.
func TestResolveSourceCredentialsOtherTypes(t *testing.T) {
	stored := json.RawMessage(`{"connection_string":"postgresql://u:p@h/db"}`)
	out, err := resolveSourceCredentials(credentialRequest{sourceType: "sql_database", stored: stored, existing: true})
	if err != nil || string(out) != string(stored) {
		t.Fatalf("update keep: out = %s, err = %v", out, err)
	}
	if _, err := resolveSourceCredentials(credentialRequest{sourceType: "sql_database"}); err == nil {
		t.Fatal("create without credentials accepted")
	}
	bad := json.RawMessage(`{"connection_string":"mysql://u:p@h/db"}`)
	if _, err := resolveSourceCredentials(credentialRequest{sourceType: "sql_database", stored: bad, existing: true, checkKept: true}); err == nil {
		t.Fatal("test with kept, invalid credentials accepted")
	}
}

// A refusal a person resolves by entering secrets says which, and where they
// go: the MCP tools take no secrets and pass this on instead.
func TestRestAPICredentialsRefusalNamesWhatToEnter(t *testing.T) {
	refusal := func(t *testing.T, err error) *ErrInvalidSourceCredentials {
		t.Helper()
		var invalid *ErrInvalidSourceCredentials
		if !errors.As(err, &invalid) {
			t.Fatalf("error = %v, want *ErrInvalidSourceCredentials", err)
		}
		return invalid
	}
	t.Run("every missing name on a new pipeline", func(t *testing.T) {
		_, err := resolveSourceCredentials(credentialRequest{sourceType: "rest_api", config: json.RawMessage(credCfgTwo)})
		got := refusal(t, err)
		if got.Field != "secrets.api_key" || strings.Join(got.EnterSecrets, ",") != "api_key,tenant" ||
			strings.Join(got.SendsTo, ",") != "https://api.example.com" {
			t.Errorf("refusal = %+v", got)
		}
	})
	t.Run("only the new name when the others are stored", func(t *testing.T) {
		_, err := resolveSourceCredentials(credentialRequest{
			sourceType: "rest_api", config: json.RawMessage(credCfgTwo), stored: json.RawMessage(credStoredOne), existing: true,
		})
		if got := refusal(t, err); strings.Join(got.EnterSecrets, ",") != "tenant" {
			t.Errorf("refusal = %+v", got)
		}
	})
	t.Run("every referenced name, and only the new origin, after a move", func(t *testing.T) {
		_, err := resolveSourceCredentials(credentialRequest{
			sourceType: "rest_api", config: json.RawMessage(credCfgMoved), stored: json.RawMessage(credStoredOne), existing: true,
		})
		got := refusal(t, err)
		if got.Field != "secrets.api_key" || strings.Join(got.EnterSecrets, ",") != "api_key" ||
			strings.Join(got.SendsTo, ",") != "https://other.example.net" {
			t.Errorf("refusal = %+v", got)
		}
	})
}
