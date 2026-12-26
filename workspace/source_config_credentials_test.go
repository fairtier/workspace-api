package workspace

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// Every source type but rest_api (which takes {"$secret"} references) refuses
// a credential-named key anywhere in source_config: that file is rendered
// into git in clear, and credentials belong in source_credentials.
func TestSourceConfigRefusesCredentialKeys(t *testing.T) {
	refused := []struct{ sourceType, cfg, field string }{
		{"sql_database", `{"tables":["users"],"password":"x"}`, "password"},
		{"sql_database", `{"tables_config":[{"name":"u","access_token":"x","incremental":{"cursor_path":"id"}}]}`, "tables_config[0].access_token"},
		{"sql_database", `{"connection_string":"postgresql://u:p@db/x"}`, "connection_string"},
		{"filesystem", `{"bucket_url":"s3://b","aws_secret_access_key":"x"}`, "aws_secret_access_key"},
		{"filesystem", `{"bucket_url":"s3://b","credentials":{"access_key_id":"x"}}`, "credentials"},
		{"google_sheets", `{"spreadsheet_url_or_id":"abc","clientSecret":"x"}`, "clientSecret"},
		{"google_sheets", `{"spreadsheet_url_or_id":"abc","service_account_key":{}}`, "service_account_key"},
		{"duckdb", `{"extension":"pdf","tables":[{"name":"p","query":"SELECT 1"}],"apiKey":"x"}`, "apiKey"},
		{"duckdb", `{"extension":"pdf","tables":[{"name":"p","query":"SELECT 1","x_auth":"x"}]}`, "tables[0].x_auth"},
		{"file_upload", `{"files":[],"refresh_token":"x"}`, "refresh_token"},
	}
	for _, c := range refused {
		err := validateSourceConfig(c.sourceType, json.RawMessage(c.cfg), "append", "")
		var invalid *ErrInvalidSourceConfig
		if !errors.As(err, &invalid) || invalid.Field != c.field || !strings.Contains(invalid.Msg, "source_credentials") {
			t.Errorf("%s %s: err = %v, want a refusal on %s", c.sourceType, c.cfg, err, c.field)
		}
		if err != nil && strings.Contains(err.Error(), `"x"`) {
			t.Errorf("the refusal echoes the value: %v", err)
		}
	}

	// Today's configs of every type, from the guided forms, the tests here
	// and the demo workspace, still save.
	accepted := []struct{ sourceType, cfg string }{
		{"sql_database", `{"tables":["users","orders"]}`},
		{"sql_database", `{"tables_config":[{"name":"users","incremental":{"cursor_path":"id","initial_value":0}}],"chunk_size":10000,"backend":"pyarrow"}`},
		{"filesystem", `{"bucket_url":"s3://my-bucket","file_glob":"","tables":[{"file_glob":"yellow_tripdata_202[45]-*.parquet","name":"yellow_trips"}]}`},
		{"filesystem", `{"bucket_url":"https://example.com/data/","tables":[{"name":"t","files":["a.csv"]}]}`},
		{"google_sheets", `{"range_names":["Sheet1!A1:D"],"spreadsheet_url_or_id":"https://docs.google.com/spreadsheets/d/1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms"}`},
		{"duckdb", `{"extension":"mysql","attach":"host={host} user={user} password={password} database=shop","tables":[{"name":"orders","cursor_column":"updated_at","initial_value":"2024-01-01","primary_key":"id"}]}`},
		{"duckdb", `{"extensions":["gdrive","pdf"],"tables":[{"name":"invoices","query":"SELECT page, text FROM read_pdf('gdrive://id:1a2b3c')"}]}`},
		{"file_upload", `{"files":[{"file":"export.csv","name":"export","size_bytes":10,"uploaded_at":"2026-01-01T00:00:00Z"}]}`},
	}
	for _, c := range accepted {
		if err := validateSourceConfig(c.sourceType, json.RawMessage(c.cfg), "append", ""); err != nil {
			t.Errorf("%s %s: %v, want it to save", c.sourceType, c.cfg, err)
		}
	}

	// A key that is no credential but no setting either is refused as what
	// it is (published schemas, step 8): the worker never reads
	// tables_config[].primary_key, so it never did anything.
	err := validateSourceConfig("sql_database", json.RawMessage(`{"tables_config":[{"name":"users","primary_key":"id"}]}`), "append", "")
	var invalid *ErrInvalidSourceConfig
	if !errors.As(err, &invalid) || invalid.Field != "tables_config[0].primary_key" || !strings.Contains(invalid.Msg, "not a sql_database setting") {
		t.Errorf("err = %v, want tables_config[0].primary_key refused as no setting", err)
	}
}

func TestIsCredentialConfigKey(t *testing.T) {
	for name, want := range map[string]bool{
		"password": true, "db_password": true, "passwd": true, "secret": true, "client_secret": true,
		"clientSecret": true, "access_token": true, "refreshToken": true, "api_key": true, "apiKey": true,
		"APIKey": true, "access_key_id": true, "secret_access_key": true, "service_account_key": true,
		"private_key": true, "credentials": true, "connection_string": true, "authorization": true,
		"x_auth": true, "authKey": true, "oauth": true, "cookie": true,
		"AWSAccessKeyId": true, "ssh_key": true, "hmac_key": true, "password2": true, "Password1": true,
		"connection-string": true, "connectionURI": true,
		"primary_key": false, "merge_key": false, "cursor_path": false, "cursor_column": false, "key": false,
		"sort_key": false, "author": false, "authority": false, "tables": false, "file_glob": false,
		"bucket_url": false, "spreadsheet_url_or_id": false, "range_names": false, "attach": false,
		"initial_value": false, "query": false, "extensions": false, "files": false, "keyword": false,
	} {
		if got := isCredentialConfigKey(name); got != want {
			t.Errorf("isCredentialConfigKey(%q) = %v, want %v", name, got, want)
		}
	}
}
