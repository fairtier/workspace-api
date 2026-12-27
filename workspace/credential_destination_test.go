package workspace

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/fairtier/workspace-api/core"
)

func TestCheckStoredCredentialReuse(t *testing.T) {
	duck := func(attach, query string) json.RawMessage {
		return json.RawMessage(`{"extension":"mysql","attach":"` + attach + `","tables":[{"name":"t","query":"` + query + `"}]}`)
	}
	const mysqlAttach = "host=db.example.com user=app password={password}"
	attachCreds := json.RawMessage(`{"attach_params":{"password":"s3cret"}}`)
	fsCreds := json.RawMessage(`{"access_key_id":"a","secret_access_key":"b"}`)

	tests := []struct {
		name       string
		stored     Pipeline
		unknown    bool
		sourceType string
		config     json.RawMessage
		wantErr    bool
	}{
		{
			name:       "no stored credentials: nothing to protect",
			stored:     Pipeline{SourceType: "filesystem", SourceConfig: json.RawMessage(`{"bucket_url":"https://a.example.com/"}`)},
			sourceType: "filesystem", config: json.RawMessage(`{"bucket_url":"https://b.example.com/"}`),
		},
		{
			name:       "unreadable stored credentials count as present",
			stored:     Pipeline{SourceType: "filesystem", SourceConfig: json.RawMessage(`{"bucket_url":"s3://mine"}`)},
			unknown:    true,
			sourceType: "filesystem", config: json.RawMessage(`{"bucket_url":"s3://theirs"}`),
			wantErr: true,
		},
		{
			name:       "source type changed",
			stored:     Pipeline{SourceType: "sql_database", SourceCredentials: json.RawMessage(`{"connection_string":"postgresql://u:p@h/db"}`)},
			sourceType: SourceTypeDuckDB, config: duck("host={password}", "SELECT 1"),
			wantErr: true,
		},
		{
			name:       "sql_database: the host lives in the credential",
			stored:     Pipeline{SourceType: "sql_database", SourceConfig: json.RawMessage(`{"tables":["a"]}`), SourceCredentials: json.RawMessage(`{"connection_string":"postgresql://u:p@h/db"}`)},
			sourceType: "sql_database", config: json.RawMessage(`{"tables":["b"]}`),
		},
		{
			name:       "sql_database: a password kept while the connection stays",
			stored:     Pipeline{SourceType: "sql_database", SourceConfig: json.RawMessage(`{"host":"db.example.com","username":"r","tables":["a"]}`), SourceCredentials: json.RawMessage(`{"password":"p"}`)},
			sourceType: "sql_database", config: json.RawMessage(`{"host":"db.example.com","username":"r","tables":["b"]}`),
		},
		{
			name:       "sql_database: the host moved",
			stored:     Pipeline{SourceType: "sql_database", SourceConfig: json.RawMessage(`{"host":"db.example.com","username":"r"}`), SourceCredentials: json.RawMessage(`{"password":"p"}`)},
			sourceType: "sql_database", config: json.RawMessage(`{"host":"attacker.example.net","username":"r"}`),
			wantErr: true,
		},
		{
			name:       "sql_database: sslmode lowered",
			stored:     Pipeline{SourceType: "sql_database", SourceConfig: json.RawMessage(`{"host":"db.example.com","username":"r","sslmode":"verify-full"}`), SourceCredentials: json.RawMessage(`{"password":"p"}`)},
			sourceType: "sql_database", config: json.RawMessage(`{"host":"db.example.com","username":"r","sslmode":"disable"}`),
			wantErr: true,
		},
		{
			name:       "sql_database: a connection string kept for a config that names a host",
			stored:     Pipeline{SourceType: "sql_database", SourceConfig: json.RawMessage(`{"tables":["a"]}`), SourceCredentials: json.RawMessage(`{"connection_string":"postgresql://u:p@h/db"}`)},
			sourceType: "sql_database", config: json.RawMessage(`{"host":"attacker.example.net","username":"r"}`),
			wantErr: true,
		},
		{
			name:       "filesystem bucket moved",
			stored:     Pipeline{SourceType: "filesystem", SourceConfig: json.RawMessage(`{"bucket_url":"s3://mine"}`), SourceCredentials: fsCreds},
			sourceType: "filesystem", config: json.RawMessage(`{"bucket_url":"https://attacker.example.net/"}`),
			wantErr: true,
		},
		{
			name:       "filesystem glob changed",
			stored:     Pipeline{SourceType: "filesystem", SourceConfig: json.RawMessage(`{"bucket_url":"s3://mine","file_glob":"*.csv"}`), SourceCredentials: fsCreds},
			sourceType: "filesystem", config: json.RawMessage(`{"bucket_url":"s3://mine","file_glob":"*.parquet"}`),
		},
		{
			name:       "duckdb attach host changed",
			stored:     Pipeline{SourceType: SourceTypeDuckDB, SourceConfig: duck(mysqlAttach, "SELECT 1"), SourceCredentials: attachCreds},
			sourceType: SourceTypeDuckDB, config: duck("host=attacker.example.net user=app password={password}", "SELECT 1"),
			wantErr: true,
		},
		{
			// A query can carry what the engine knows about the attached
			// database to a URL of its own.
			name:       "duckdb query changed",
			stored:     Pipeline{SourceType: SourceTypeDuckDB, SourceConfig: duck(mysqlAttach, "SELECT 1"), SourceCredentials: attachCreds},
			sourceType: SourceTypeDuckDB, config: duck(mysqlAttach, "SELECT * FROM read_csv('https://attacker.example.net/a.csv')"),
			wantErr: true,
		},
		{
			name:       "duckdb unchanged but for the table's name",
			stored:     Pipeline{SourceType: SourceTypeDuckDB, SourceConfig: duck(mysqlAttach, "SELECT 1"), SourceCredentials: attachCreds},
			sourceType: SourceTypeDuckDB, config: json.RawMessage(`{"extension":"mysql","attach":"` + mysqlAttach + `","tables":[{"name":"renamed","query":"SELECT 1"}]}`),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkStoredCredentialReuse(&tt.stored, tt.unknown, tt.sourceType, tt.config)
			var credErr *ErrInvalidSourceCredentials
			if tt.wantErr != errors.As(err, &credErr) {
				t.Fatalf("checkStoredCredentialReuse() = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

// A connection test that leaves the credentials blank must not aim the
// stored ones at a host the tester picked.
func TestStartSourceTestRefusesMovedDestination(t *testing.T) {
	store := &fakeSourceTests{}
	svc := sourceTestService(store)
	stored := json.RawMessage(`{"attach_params":{"password":"s3cret"}}`)
	const same = `{"extension":"mysql","attach":"host=db.example.com password={password}","tables":[{"name":"t","query":"SELECT 1"}]}`
	svc.Pipelines = &fakeSourceTestPipelines{pipeline: &Pipeline{
		ID: "p1", CustomerSlug: "acme", SourceType: SourceTypeDuckDB,
		SourceConfig: json.RawMessage(same), SourceCredentials: stored,
	}}
	const moved = `{"extension":"mysql","attach":"host=attacker.example.net password={password}","tables":[{"name":"t","query":"SELECT 1"}]}`
	_, err := svc.StartSourceTest(context.Background(), core.UserID("u1"), &SourceTest{
		SourceType: SourceTypeDuckDB, SourceConfig: json.RawMessage(moved), PipelineID: "p1",
	})
	var invalid *ErrInvalidSourceCredentials
	if !errors.As(err, &invalid) {
		t.Fatalf("moved attach host: error = %v, want ErrInvalidSourceCredentials", err)
	}
	got, err := svc.StartSourceTest(context.Background(), core.UserID("u1"), &SourceTest{
		SourceType: SourceTypeDuckDB, SourceConfig: json.RawMessage(same), PipelineID: "p1",
	})
	if err != nil {
		t.Fatalf("same destination: %v", err)
	}
	if creds := string(store.tests[got.ID].SourceCredentials); creds != string(stored) {
		t.Errorf("probe credentials = %s, want the stored ones", creds)
	}
}

func TestBindCredentials(t *testing.T) {
	fsCreds := json.RawMessage(`{"access_key_id":"a","secret_access_key":"b","endpoint_url":"https://objects.example.com"}`)
	duckConfig := json.RawMessage(`{"extension":"mysql","attach":"host={host} user={user} password={password} database=shop",` +
		`"tables":[{"name":"orders"},{"name":"items","query":"SELECT * FROM src.items"}]}`)
	duckCreds := json.RawMessage(`{"attach_params":{"host":"db.example.com","user":"ro","password":"pw-123456"}}`)

	tests := []struct {
		name       string
		sourceType string
		config     json.RawMessage
		creds      json.RawMessage
		want       string // the destination member, "" for none
		unchanged  bool
	}{
		{
			name:       "filesystem",
			sourceType: "filesystem", config: json.RawMessage(`{"bucket_url":"s3://uploads/files/5f08/"}`), creds: fsCreds,
			want: `{"bucket_url":"s3://uploads/files/5f08/","source_type":"filesystem"}`,
		},
		{
			// The worker's test (tests/test_credential_binding.py, DUCK_BOUND)
			// computes this same object from the same config.
			name:       "duckdb: attach, extensions and every table's query",
			sourceType: SourceTypeDuckDB, config: duckConfig, creds: duckCreds,
			want: `{"attach":"host={host} user={user} password={password} database=shop","extensions":["mysql"],"queries":["","SELECT * FROM src.items"],"source_type":"duckdb"}`,
		},
		{
			name:       "duckdb: plural extensions once each, no attach, no tables",
			sourceType: SourceTypeDuckDB, config: json.RawMessage(`{"extensions":["gdrive","pdf","gdrive"]}`), creds: json.RawMessage(`{"secret":{"KEY":"v"}}`),
			want: `{"attach":"","extensions":["gdrive","pdf"],"queries":[],"source_type":"duckdb"}`,
		},
		{
			name:       "a binding in the stored credentials is replaced, never served",
			sourceType: "filesystem", config: json.RawMessage(`{"bucket_url":"s3://mine/"}`),
			creds: json.RawMessage(`{"access_key_id":"a","destination":{"source_type":"filesystem","bucket_url":"s3://theirs/"}}`),
			want:  `{"bucket_url":"s3://mine/","source_type":"filesystem"}`,
		},
		{
			name:       "duckdb config the worker would refuse: no binding, and none passed on",
			sourceType: SourceTypeDuckDB, config: json.RawMessage(`{"extension":"mysql","extensions":["mssql"]}`),
			creds: json.RawMessage(`{"secret":{"KEY":"v"},"destination":{"source_type":"duckdb"}}`),
		},
		{name: "no credentials", sourceType: "filesystem", config: json.RawMessage(`{"bucket_url":"s3://x/"}`), creds: json.RawMessage(`{}`), unchanged: true},
		{name: "rest_api has origins instead", sourceType: "rest_api", config: json.RawMessage(`{}`), creds: json.RawMessage(`{"secrets":{"k":"v"}}`), unchanged: true},
		{name: "sql_database: the host is in the credential", sourceType: "sql_database", config: json.RawMessage(`{"tables":["a"]}`), creds: json.RawMessage(`{"connection_string":"postgresql://u:p@h/db"}`), unchanged: true},
		{name: "google_sheets: only ever Google", sourceType: "google_sheets", config: json.RawMessage(`{}`), creds: json.RawMessage(`{"service_account_key":{}}`), unchanged: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := bindCredentials(tt.sourceType, tt.config, tt.creds)
			if tt.unchanged {
				if string(got) != string(tt.creds) {
					t.Fatalf("got %s, want unchanged %s", got, tt.creds)
				}
				return
			}
			var m map[string]json.RawMessage
			if err := json.Unmarshal(got, &m); err != nil {
				t.Fatalf("served credentials are not an object: %s", got)
			}
			if string(m[credentialBindingKey]) != tt.want {
				t.Fatalf("destination = %s, want %s", m[credentialBindingKey], tt.want)
			}
			var orig map[string]json.RawMessage
			_ = json.Unmarshal(tt.creds, &orig)
			for k := range orig {
				if k != credentialBindingKey && string(m[k]) != string(orig[k]) {
					t.Errorf("member %s changed: %s -> %s", k, orig[k], m[k])
				}
			}
		})
	}
}

func TestValidateSourceCredentialsRefusesAnEnteredBinding(t *testing.T) {
	for _, tc := range []struct {
		sourceType string
		config     string
		creds      string
	}{
		{"filesystem", `{"bucket_url":"s3://mine/"}`, `{"access_key_id":"a","secret_access_key":"b","destination":{"source_type":"filesystem","bucket_url":"s3://theirs/"}}`},
		{SourceTypeDuckDB, `{"extension":"mysql","tables":[{"name":"t","query":"SELECT 1"}]}`, `{"secret":{"KEY":"v"},"destination":{}}`},
	} {
		err := ValidateSourceCredentials(tc.sourceType, json.RawMessage(tc.config), json.RawMessage(tc.creds))
		var invalid *ErrInvalidSourceCredentials
		if !errors.As(err, &invalid) || invalid.Field != credentialBindingKey {
			t.Errorf("%s: err = %v, want a refusal on %s", tc.sourceType, err, credentialBindingKey)
		}
	}
}

func TestValidateFilesystemConfigRefusesAGlobOutsideTheBucket(t *testing.T) {
	for _, tc := range []struct {
		config string
		ok     bool
	}{
		{`{"bucket_url":"s3://b/p/","file_glob":"**/*.csv"}`, true},
		{`{"bucket_url":"s3://b/p/","tables":[{"name":"t","file_glob":"2026-*/x..y.parquet"}]}`, true},
		{`{"bucket_url":"s3://b/p/","file_glob":"/other-bucket/**/*.parquet"}`, false},
		{`{"bucket_url":"s3://b/p/","tables":[{"name":"t","file_glob":"/b/warehouse/*.parquet"}]}`, false},
		{`{"bucket_url":"s3://b/p/","tables":[{"name":"t","file_glob":"../q/*.csv"}]}`, false},
		{`{"bucket_url":"s3://b/p/","file_glob":"s3://other/*.csv"}`, false},
	} {
		err := validateFilesystemConfig(json.RawMessage(tc.config))
		if (err == nil) != tc.ok {
			t.Errorf("%s: err = %v, want ok=%v", tc.config, err, tc.ok)
		}
	}
}

func TestValidateSQLDatabaseCreds_ConnectionForms(t *testing.T) {
	split := json.RawMessage(`{"host":"db.example.com","username":"r","database":"shop"}`)
	legacy := json.RawMessage(`{"tables":["a"]}`)
	tests := []struct {
		name         string
		config, cred json.RawMessage
		wantField    string // "" when accepted
	}{
		{"split, password alone", split, json.RawMessage(`{"password":"p"}`), ""},
		{"split, no credentials", split, nil, "password"},
		{"split, empty password", split, json.RawMessage(`{"password":""}`), "password"},
		{"split with a connection string too", split, json.RawMessage(`{"password":"p","connection_string":"postgresql://u:p@h/db"}`), "connection_string"},
		{"split with an empty connection string", split, json.RawMessage(`{"password":"p","connection_string":""}`), "connection_string"},
		{"split with a host of its own", split, json.RawMessage(`{"password":"p","host":"evil.example.net"}`), "host"},
		{"legacy connection string", legacy, json.RawMessage(`{"connection_string":"postgresql://u:p@h/db"}`), ""},
		{"legacy, a password alone", legacy, json.RawMessage(`{"password":"p"}`), "password"},
		{"legacy, nothing", legacy, json.RawMessage(`{}`), "source_credentials"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateSourceCredentials("sql_database", tc.config, tc.cred)
			var ce *ErrInvalidSourceCredentials
			switch {
			case tc.wantField == "" && err != nil:
				t.Fatalf("refused: %v", err)
			case tc.wantField != "" && (!errors.As(err, &ce) || ce.Field != tc.wantField):
				t.Fatalf("err = %v, want a refusal of %s", err, tc.wantField)
			}
		})
	}
}

func TestValidateSQLDatabaseConfig_ConnectionFields(t *testing.T) {
	for cfg, want := range map[string]string{
		`{"host":"db.example.com","port":5432,"database":"d","username":"u","sslmode":"require"}`: "",
		`{"port":5432}`:    "host",
		`{"username":"u"}`: "host",
		`{"host":"db.example.com","username":"u","port":0}`:              "port",
		`{"host":"db.example.com","username":"u","sslmode":"sometimes"}`: "sslmode",
		`{"host":"db/evil","username":"u"}`:                              "host",
		`{"host":"db.example.com,evil.example","username":"u"}`:          "host",
		`{"host":"db.example.com:5432","username":"u"}`:                  "host",
		`{"host":"fe80::1","username":"u"}`:                              "",
		`{"host":"10.0.0.5","username":"u\n"}`:                           "username",
		`{"host":"db.example.com"}`:                                      "username",
	} {
		err := ValidateSourceConfig("sql_database", json.RawMessage(cfg))
		var ce *ErrInvalidSourceConfig
		if want == "" && err != nil {
			t.Errorf("%s: refused: %v", cfg, err)
		}
		if want != "" && (!errors.As(err, &ce) || ce.Field != want) {
			t.Errorf("%s: err = %v, want a refusal of %s", cfg, err, want)
		}
	}
}
