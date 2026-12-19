package workspace

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// restAPICorpusCase is one file of the corpus shared with dlt-worker
// (testdata/rest_api, vendored by `make rest-api-schema`). Both repos run it,
// so the save path and the worker accept and refuse the same configs — and
// blame the same field.
type restAPICorpusCase struct {
	Description      string          `json:"description"`
	WriteDisposition string          `json:"write_disposition"`
	MergeStrategy    string          `json:"merge_strategy"`
	SourceConfig     json.RawMessage `json:"source_config"`
	ExpectField      string          `json:"expect_field"`
}

func loadRestAPICorpus(t *testing.T, kind string) map[string]restAPICorpusCase {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join("testdata", "rest_api", kind, "*.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) == 0 {
		t.Fatalf("no %s cases in testdata/rest_api: run `make rest-api-schema`", kind)
	}
	out := make(map[string]restAPICorpusCase, len(paths))
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		var c restAPICorpusCase
		dec := json.NewDecoder(strings.NewReader(string(raw)))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&c); err != nil {
			t.Fatalf("%s: %v", p, err)
		}
		out[filepath.Base(p)] = c
	}
	return out
}

func TestRestAPICorpusValid(t *testing.T) {
	for name, c := range loadRestAPICorpus(t, "valid") {
		t.Run(name, func(t *testing.T) {
			if err := validateRestAPISourceConfig(c.SourceConfig, c.WriteDisposition, c.MergeStrategy); err != nil {
				t.Fatalf("%s: refused: %v", c.Description, err)
			}
		})
	}
}

func TestRestAPICorpusInvalid(t *testing.T) {
	for name, c := range loadRestAPICorpus(t, "invalid") {
		t.Run(name, func(t *testing.T) {
			if c.ExpectField == "" {
				t.Fatal("an invalid case must name expect_field")
			}
			err := validateRestAPISourceConfig(c.SourceConfig, c.WriteDisposition, c.MergeStrategy)
			if err == nil {
				t.Fatalf("%s: accepted", c.Description)
			}
			var invalid *ErrInvalidSourceConfig
			if !errors.As(err, &invalid) {
				t.Fatalf("%s: error %T %v, want *ErrInvalidSourceConfig", c.Description, err, err)
			}
			if invalid.Field != c.ExpectField {
				t.Errorf("%s: field = %q, want %q (%s)", c.Description, invalid.Field, c.ExpectField, invalid.Msg)
			}
		})
	}
}

// The schema is embedded: if it stopped resolving, every rest_api save would
// fail with an internal error instead of a field.
func TestRestAPISchemaLoads(t *testing.T) {
	if _, err := restAPISchema(); err != nil {
		t.Fatal(err)
	}
}

func TestRestAPISourceConfigChecks(t *testing.T) {
	const base = `"client":{"base_url":"https://api.example.com/v1/"}`
	tests := []struct {
		name, cfg, wd, ms string
		field, msg        string // field "" = valid
	}{
		{
			name: "bare string resource is dlt's shorthand",
			cfg:  `{` + base + `,"resources":["orders"]}`,
		},
		{
			name: "child resource resolving from its parent",
			cfg: `{` + base + `,"resources":[{"name":"orders","endpoint":{"path":"orders"}},` +
				`{"name":"items","endpoint":{"path":"orders/{resources.orders.id}/items"}},` +
				`{"name":"notes","endpoint":{"path":"notes","params":{"order":{"type":"resolve","resource":"orders","field":"id"}}}}]}`,
		},
		{
			name:  "old shape names the key to move",
			cfg:   `{"base_url":"https://api.example.com","resources":[{"name":"u","endpoint":"/u"}]}`,
			field: "base_url", msg: "old source_config format (top-level base_url)",
		},
		{
			name:  "old shape incremental",
			cfg:   `{` + base + `,"resources":["u"],"incremental":{"cursor_path":"id"}}`,
			field: "incremental", msg: "endpoint.incremental",
		},
		{
			name:  "duplicate resource names",
			cfg:   `{` + base + `,"resources":["orders",{"name":"orders","endpoint":{"path":"o2"}}]}`,
			field: "resources[1].name", msg: `two resources are named "orders"`,
		},
		{
			name:  "resolve param names a missing resource",
			cfg:   `{` + base + `,"resources":[{"name":"items","endpoint":{"path":"items","params":{"order":{"type":"resolve","resource":"orderz","field":"id"}}}}]}`,
			field: "resources[0].endpoint.params.order.resource", msg: `"orderz"`,
		},
		{
			name:  "path placeholder names a missing resource",
			cfg:   `{` + base + `,"resources":[{"name":"items","endpoint":{"path":"orders/{resources.orderz.id}/items"}}]}`,
			field: "resources[0].endpoint.path", msg: `"orderz"`,
		},
		{
			name: "pipeline merge needs a primary key",
			cfg:  `{` + base + `,"resources":[{"name":"orders","endpoint":{"path":"orders"}}]}`,
			wd:   "merge", field: "resources[0].primary_key", msg: "needs a primary_key",
		},
		{
			name: "primary key from resource_defaults satisfies merge",
			cfg:  `{` + base + `,"resource_defaults":{"primary_key":"id"},"resources":["orders"]}`,
			wd:   "merge",
		},
		{
			name: "a resource's own append overrides the pipeline's merge",
			cfg:  `{` + base + `,"resources":[{"name":"orders","write_disposition":"append","endpoint":{"path":"orders"}}]}`,
			wd:   "merge",
		},
		{
			name:  "a resource's own merge needs a key under an append pipeline",
			cfg:   `{` + base + `,"resources":[{"name":"orders","write_disposition":{"disposition":"merge","strategy":"upsert"},"endpoint":{"path":"orders"}}]}`,
			wd:    "append",
			field: "resources[0].primary_key", msg: "needs a primary_key",
		},
		{
			name: "pipeline merge strategy outside Iceberg's",
			cfg:  `{` + base + `,"resources":[{"name":"o","primary_key":"id","endpoint":{"path":"o"}}]}`,
			wd:   "merge", ms: "scd2", field: "merge_strategy", msg: "upsert or insert-only",
		},
		{
			name:  "base_url must be absolute http(s)",
			cfg:   `{"client":{"base_url":"api.example.com/v1"},"resources":["o"]}`,
			field: "client.base_url", msg: "absolute http:// or https:// URL",
		},
		{
			name:  "base_url ftp is refused",
			cfg:   `{"client":{"base_url":"ftp://api.example.com/"},"resources":["o"]}`,
			field: "client.base_url",
		},
		{
			name: "absolute path on the base origin",
			cfg:  `{` + base + `,"resources":[{"name":"o","endpoint":{"path":"https://API.example.com:443/v2/o"}}]}`,
		},
		{
			name:  "absolute path on another origin",
			cfg:   `{` + base + `,"resources":[{"name":"o","endpoint":{"path":"https://elsewhere.example.net/o"}}]}`,
			field: "resources[0].endpoint.path", msg: "on client.base_url's origin (https://api.example.com)",
		},
		{
			name:  "forced reference: auth secret as a plain string",
			cfg:   `{"client":{"base_url":"https://api.example.com/","auth":{"type":"bearer","token":"sk_live_abc"}},"resources":["o"]}`,
			field: "client.auth.token", msg: `must be a {"$secret": "<name>"} reference`,
		},
		{
			name:  "forced reference: secret-named header",
			cfg:   `{"client":{"base_url":"https://api.example.com/","headers":{"X-Api-Key":"abc"}},"resources":["o"]}`,
			field: "client.headers.X-Api-Key", msg: `must be a {"$secret": "<name>"} reference`,
		},
		{
			name: "forced reference: param binding is not a secret",
			cfg:  `{` + base + `,"resources":["tokens",{"name":"t","endpoint":{"path":"t","params":{"token_id":{"type":"resolve","resource":"tokens","field":"id"}}}}]}`,
		},
		{
			name:  "no reference in base_url",
			cfg:   `{"client":{"base_url":{"$secret":"url"}},"resources":["o"]}`,
			field: "client.base_url",
		},
		{
			name:  "refused key",
			cfg:   `{` + base + `,"resources":[{"name":"o","processing_steps":[{"filter":"x"}]}]}`,
			field: "resources[0].processing_steps",
		},
		{
			name:  "unknown top-level key",
			cfg:   `{` + base + `,"resources":["o"],"sources":[]}`,
			field: "sources", msg: "not allowed",
		},
		{
			name: "null in a paginator field reaches the Go checks as absent",
			cfg: `{"client":{"base_url":"https://api.example.com/v1/","paginator":{"type":"page_number","total_path":null}},` +
				`"resources":[{"name":"o","endpoint":{"path":"o"}}]}`,
			wd: "merge", field: "resources[0].primary_key", msg: "needs a primary_key",
		},
		{
			name:  "leading space does not hide an absolute path",
			cfg:   `{` + base + `,"resources":[{"name":"o","endpoint":{"path":" https://elsewhere.example.net/o"}}]}`,
			field: "resources[0].endpoint.path",
		},
		{
			name:  "a tab inside the scheme does not hide an absolute path",
			cfg:   `{` + base + `,"resources":[{"name":"o","endpoint":{"path":"\tht\ttps://elsewhere.example.net/o"}}]}`,
			field: "resources[0].endpoint.path",
		},
		{
			name:  "scheme without slashes is still absolute",
			cfg:   `{` + base + `,"resources":[{"name":"o","endpoint":{"path":"HTTPS:elsewhere.example.net/o"}}]}`,
			field: "resources[0].endpoint.path",
		},
		{
			name: "a scheme-relative path is joined to base_url by dlt",
			cfg:  `{` + base + `,"resources":[{"name":"o","endpoint":{"path":"//elsewhere.example.net/o"}}]}`,
		},
		{
			name:  "absolute URL as a resource name (dlt's default path)",
			cfg:   `{` + base + `,"resources":["https://elsewhere.example.net/o"]}`,
			field: "resources[0]",
		},
		{
			name:  "resource_defaults endpoint path on another origin",
			cfg:   `{` + base + `,"resource_defaults":{"endpoint":{"path":"https://elsewhere.example.net/o"}},"resources":["o"]}`,
			field: "resource_defaults.endpoint.path",
		},
		{
			name:  "resource_defaults resolve param names a missing resource",
			cfg:   `{` + base + `,"resource_defaults":{"endpoint":{"params":{"p":{"type":"resolve","resource":"nope","field":"id"}}}},"resources":["o"]}`,
			field: "resource_defaults.endpoint.params.p.resource",
		},
		{
			name:  "placeholder with an empty field still names a resource",
			cfg:   `{` + base + `,"resources":[{"name":"o","endpoint":{"path":"x/{resources.nope.}"}}]}`,
			field: "resources[0].endpoint.path",
		},
		{
			name:  "user and password in base_url",
			cfg:   `{"client":{"base_url":"https://bob:pw@api.example.com/"},"resources":["o"]}`,
			field: "client.base_url", msg: "must not carry a user or password",
		},
		{
			name:  "user in an absolute path",
			cfg:   `{` + base + `,"resources":[{"name":"o","endpoint":{"path":"https://bob@api.example.com/o"}}]}`,
			field: "resources[0].endpoint.path", msg: "must not carry a user or password",
		},
		{
			name:  "any scheme makes a path absolute to dlt",
			cfg:   `{` + base + `,"resources":[{"name":"o","endpoint":{"path":"ftp://api.example.com/o"}}]}`,
			field: "resources[0].endpoint.path",
		},
		{
			name:  "a colon before the first slash reads as a scheme",
			cfg:   `{` + base + `,"resources":[{"name":"o","endpoint":{"path":"users:search"}}]}`,
			field: "resources[0].endpoint.path",
		},
		{
			name: "a leading slash keeps a colon in the path",
			cfg:  `{` + base + `,"resources":[{"name":"o","endpoint":{"path":"/users:search"}}]}`,
		},
		{
			name:  "the endpoint shorthand is a path",
			cfg:   `{` + base + `,"resources":[{"name":"o","endpoint":"https://elsewhere.example.net/o"}]}`,
			field: "resources[0].endpoint",
		},
		{
			name: "an endpoint's token URL on client.auth's token origin",
			cfg: `{"client":{"base_url":"https://api.example.com/","auth":{"type":"oauth2_client_credentials","access_token_url":"https://login.example.org/t","client_id":"i","client_secret":{"$secret":"cs"}}},` +
				`"resources":[{"name":"o","endpoint":{"path":"o","auth":{"type":"oauth2_client_credentials","access_token_url":"https://login.example.org/t2","client_id":"i","client_secret":{"$secret":"cs"}}}}]}`,
		},
		{
			name: "an endpoint's token URL on another origin",
			cfg: `{` + base + `,"resources":[{"name":"o","endpoint":{"path":"o",` +
				`"auth":{"type":"oauth2_client_credentials","access_token_url":"https://login.example.org/t","client_id":"i","client_secret":{"$secret":"cs"}}}}]}`,
			field: "resources[0].endpoint.auth.access_token_url", msg: "must be on client.base_url's origin",
		},
		{
			name:  "resource_defaults' token URL on another origin",
			cfg:   `{` + base + `,"resource_defaults":{"endpoint":{"auth":{"type":"oauth2_client_credentials","access_token_url":"https://login.example.org/t","client_id":"i","client_secret":{"$secret":"cs"}}}},"resources":["o"]}`,
			field: "resource_defaults.endpoint.auth.access_token_url",
		},
		{
			name:  "bare string auth",
			cfg:   `{"client":{"base_url":"https://api.example.com/","auth":"bearer"},"resources":["o"]}`,
			field: "client.auth",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateRestAPISourceConfig(json.RawMessage(tt.cfg), tt.wd, tt.ms)
			if tt.field == "" {
				if err != nil {
					t.Fatalf("refused: %v", err)
				}
				return
			}
			var invalid *ErrInvalidSourceConfig
			if !errors.As(err, &invalid) {
				t.Fatalf("error = %v, want *ErrInvalidSourceConfig on %s", err, tt.field)
			}
			if invalid.Field != tt.field {
				t.Errorf("field = %q, want %q (%s)", invalid.Field, tt.field, invalid.Msg)
			}
			if !strings.Contains(invalid.Msg, tt.msg) {
				t.Errorf("msg = %q, want it to contain %q", invalid.Msg, tt.msg)
			}
		})
	}
}

// A message is built from the schema, never from the value: a token typed
// into the wrong field must not come back in an error that is logged, shown
// in a notification or sent to an agent.
func TestRestAPIErrorsDoNotEchoValues(t *testing.T) {
	for _, cfg := range []string{
		`{"client":{"base_url":"https://api.example.com/","auth":{"type":"bearer","token":"sk_live_LEAK"}},"resources":["o"]}`,
		`{"client":{"base_url":"https://api.example.com/","paginator":{"type":"cursor","cursor_path":{"sk_live_LEAK":1}}},"resources":["o"]}`,
		`{"client":{"base_url":"https://api.example.com/","auth":{"type":"sk_live_LEAK"}},"resources":["o"]}`,
		`{"client":{"base_url":"https://api.example.com/"},"resources":[{"name":"o","write_disposition":"sk_live_LEAK"}]}`,
		`{"client":{"base_url":"api.example.com/?api_key=sk_live_LEAK"},"resources":["o"]}`,
		`{"client":{"base_url":"https://api.example.com/"},"resources":[{"name":"o","endpoint":{"path":"https://elsewhere.example.net/?key=sk_live_LEAK"}}]}`,
		`{"client":{"base_url":"https://api.example.com/"},"resources":[{"name":"o","endpoint":{"path":"https://[bad/?key=sk_live_LEAK"}}]}`,
	} {
		err := validateRestAPISourceConfig(json.RawMessage(cfg), "", "")
		if err == nil {
			t.Fatalf("accepted %s", cfg)
		}
		if strings.Contains(err.Error(), "LEAK") {
			t.Errorf("error echoes the value: %v", err)
		}
	}
}

func TestRestAPIOrigin(t *testing.T) {
	for in, want := range map[string]string{
		"https://API.Example.com/v1/":     "https://api.example.com",
		"https://api.example.com:443/x":   "https://api.example.com",
		"http://api.example.com:80":       "http://api.example.com",
		"http://api.example.com:8080/":    "http://api.example.com:8080",
		"HTTPS://[2001:db8::1]:8443/path": "https://[2001:db8::1]:8443",
		"ftp://api.example.com":           "",
		"/relative/path":                  "",
		"https://":                        "",
	} {
		got, ok := restAPIOrigin(in)
		if want == "" {
			if ok {
				t.Errorf("restAPIOrigin(%q) = %q, want not an origin", in, got)
			}
			continue
		}
		if got != want {
			t.Errorf("restAPIOrigin(%q) = %q, want %q", in, got, want)
		}
	}
}
