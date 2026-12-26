package workspace

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// The shared Go↔Python binding fixture: for each case, the pipeline file this
// service renders and the destination it binds the credentials to. dlt-worker
// vendors the file (scripts/vendor-workspace-api.sh there) and checks that
// PyYAML reads the file back to the same source_config and that its
// credential_binding.destination computes the same destination, so the two
// sides cannot drift apart unnoticed. Regenerate with
// UPDATE_BINDING_FIXTURE=1 go test ./workspace/ -run TestCredentialBindingFixture.
const bindingFixturePath = "testdata/credential_binding/cases.json"

type bindingCase struct {
	Name         string          `json:"name"`
	SourceType   string          `json:"source_type"`
	SourceConfig json.RawMessage `json:"source_config"`
	// File is the rendered pipelines/<slug>.yaml.
	File string `json:"file"`
	// Destination is what bindCredentials puts under "destination", null
	// for a config that gets no binding.
	Destination json.RawMessage `json:"destination"`
}

var bindingFixtureInputs = []struct{ name, sourceType, config string }{
	{"filesystem s3", "filesystem", `{"bucket_url":"s3://bucket/prefix/","file_glob":"**/*.csv"}`},
	{"filesystem tables (file upload)", "filesystem", `{"bucket_url":"s3://ft-acme/uploads/p1/","tables":[{"name":"orders","file_glob":"orders.csv"}]}`},
	{"filesystem public https", "filesystem", `{"bucket_url":"https://data.example.org/nyc/","tables":[{"name":"t","files":["a.parquet"]}]}`},
	{"duckdb attach, default and explicit query", "duckdb", `{"extension":"mysql","attach":"host={host} user={user} password={password} database=shop","tables":[{"name":"orders"},{"name":"items","query":"SELECT * FROM src.items"}]}`},
	{"duckdb plural extensions with a repeat", "duckdb", `{"extensions":["gdrive","pdf","gdrive"],"tables":[{"name":"inv","query":"SELECT * FROM read_pdf('gdrive://x')"}]}`},
	{"duckdb no attach, no tables", "duckdb", `{"extension":"webbed"}`},
	{"duckdb multi-line query starting with a space", "duckdb", `{"extension":"mysql","attach":"host={host}","tables":[{"name":"a","query":" SELECT 1\nFROM src.a"}]}`},
	{"duckdb multi-line query, every line indented", "duckdb", `{"extension":"mysql","attach":"host={host}","tables":[{"name":"a","query":"  SELECT 1\n  FROM src.a\n"}]}`},
	{"duckdb queries YAML 1.1 reads as something else", "duckdb", `{"extension":"mysql","attach":"=","tables":[{"name":"a","query":"<<"},{"name":"b","query":"yes"},{"name":"c","query":"1:20"},{"name":"d","query":"0x1F"},{"name":"e","query":"~"}]}`},
	{"duckdb CRLF, tabs and unicode", "duckdb", `{"extension":"mysql","attach":"host={host}\tport=3306","tables":[{"name":"a","query":"SELECT 'ž'\r\nFROM src.a  "}]}`},
	{"duckdb null attach and query", "duckdb", `{"extension":"mysql","attach":null,"tables":[{"name":"a","query":null}]}`},
	{"duckdb multi-line query starting with a line separator", "duckdb", `{"extension":"mysql","tables":[{"name":"a","query":"\u2028SELECT 1\nFROM src.a"}]}`},
	{"rest_api: YAML 1.1 special keys", "rest_api", `{"client":{"base_url":"https://example.com","headers":{"<<":"a","=":"b","yes":"y","1:20":"t","x":{"<<":"c"}}},"resources":[{"name":"r","endpoint":{"path":"r"}}]}`},
	{"sql_database: no binding", "sql_database", `{"tables":["orders"]}`},
	{"sql_database: the connection in the config", "sql_database", `{"host":"db.example.com","port":6432,"database":"shop","username":"reader","sslmode":"require","tables":["orders"]}`},
	{"sql_database: host and username alone", "sql_database", `{"host":"10.0.0.5","username":"reader"}`},
}

func buildBindingFixture(t *testing.T) []byte {
	t.Helper()
	cases := make([]bindingCase, 0, len(bindingFixtureInputs))
	for _, in := range bindingFixtureInputs {
		p := Pipeline{
			ID: "00000000-0000-4000-8000-000000000001", Name: "fixture", DisplayName: "fixture", DltName: "fixture",
			SourceType: in.sourceType, SourceConfig: json.RawMessage(in.config),
			DatasetName: "raw", WriteDisposition: "replace", Enabled: true,
		}
		file, err := renderPipelineFile(&p, "")
		if err != nil {
			t.Fatalf("%s: render: %v", in.name, err)
		}
		served := bindCredentials(in.sourceType, p.SourceConfig, json.RawMessage(`{"k":"v"}`))
		var m map[string]json.RawMessage
		if err := json.Unmarshal(served, &m); err != nil {
			t.Fatal(err)
		}
		dest := m[credentialBindingKey]
		if dest == nil {
			dest = json.RawMessage("null")
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, p.SourceConfig); err != nil {
			t.Fatal(err)
		}
		cases = append(cases, bindingCase{
			Name: in.name, SourceType: in.sourceType, SourceConfig: compact.Bytes(),
			File: file, Destination: dest,
		})
	}
	out, err := json.MarshalIndent(cases, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return append(out, '\n')
}

func TestCredentialBindingFixture(t *testing.T) {
	want := buildBindingFixture(t)
	if os.Getenv("UPDATE_BINDING_FIXTURE") != "" {
		if err := os.WriteFile(bindingFixturePath, want, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	got, err := os.ReadFile(filepath.Clean(bindingFixturePath))
	if err != nil {
		t.Fatalf("%v (regenerate with UPDATE_BINDING_FIXTURE=1)", err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("%s is out of date: regenerate with UPDATE_BINDING_FIXTURE=1 and re-vendor it in dlt-worker", bindingFixturePath)
	}
}
