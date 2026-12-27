package workspace

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strings"

	"github.com/fairtier/workspace-api/core"
)

// ErrInvalidSourceConfig indicates that the pipeline's sourceConfig JSON
// failed schema validation for the given source type. Field is the JSON path
// of the offending field (e.g. "base_url"), used to build a FieldViolation.
type ErrInvalidSourceConfig struct {
	Field string
	Msg   string
}

func (e *ErrInvalidSourceConfig) Error() string { return e.Msg }

// ErrInvalidSourceCredentials indicates that the pipeline's sourceCredentials
// JSON failed schema validation for the given source type. Field is the JSON
// path of the offending field, used to build a FieldViolation.
//
// A rest_api refusal that only a person entering secrets can resolve also
// says which: EnterSecrets are the referenced names that need a value in this
// save, and SendsTo the origins those values would be sent to. A client that
// may not carry secrets itself (the MCP tools) tells its user exactly that;
// the message stays as the Console has always shown it.
type ErrInvalidSourceCredentials struct {
	Field string
	Msg   string

	EnterSecrets []string
	SendsTo      []string
}

func (e *ErrInvalidSourceCredentials) Error() string { return e.Msg }

// ValidateSourceConfig validates sourceConfig JSON for the given source type,
// outside any pipeline: a rest_api config is checked without the
// pipeline-level write disposition the worker injects (a connection test has
// none). Saves go through validatePipelineSourceConfig.
func ValidateSourceConfig(sourceType string, raw json.RawMessage) error {
	return validateSourceConfig(sourceType, raw, "", "")
}

// validatePipelineSourceConfig validates a pipeline's source_config as a run
// will see it, with its write_disposition and merge_strategy. Every write path
// runs it (the API's create and update, a file's adopt, import and restore),
// so it is also where an empty write_disposition becomes the one it means.
func validatePipelineSourceConfig(p *Pipeline) error {
	defaultWriteDisposition(p)
	return validateSourceConfig(p.SourceType, p.SourceConfig, p.WriteDisposition, p.MergeStrategy)
}

// DefaultWriteDisposition is what an empty or absent write_disposition means,
// and is stored as.
const DefaultWriteDisposition = "append"

// defaultWriteDisposition stores an empty write_disposition as the one it
// means, on a create and an update alike: a read never shows it empty.
func defaultWriteDisposition(p *Pipeline) {
	if p.WriteDisposition == "" {
		p.WriteDisposition = DefaultWriteDisposition
	}
}

func validateSourceConfig(sourceType string, raw json.RawMessage, writeDisposition, mergeStrategy string) error {
	if sourceType != "rest_api" {
		if err := checkNoCredentialKeys(sourceType, raw); err != nil {
			return err
		}
	}
	var err error
	switch sourceType {
	case "rest_api":
		return validateRestAPISourceConfig(raw, writeDisposition, mergeStrategy)
	case "sql_database":
		err = validateSQLDatabaseConfig(raw)
	case "filesystem":
		err = validateFilesystemConfig(raw)
	case "google_sheets":
		err = validateGoogleSheetsConfig(raw)
	case SourceTypeFileUpload:
		err = validateFileUploadConfig(raw)
	case SourceTypeDuckDB:
		err = validateDuckDBConfig(raw)
	default:
		return &ErrInvalidSourceConfig{Field: "source_type", Msg: fmt.Sprintf("unknown source type: %q", sourceType)}
	}
	if err != nil {
		return err
	}
	// The checks above give the messages people know; the schema then
	// holds the rest, an unknown key above all (published schemas, step 8).
	return checkSourceConfigSchema(sourceType, raw)
}

// ValidateSourceCredentials validates sourceCredentials JSON for the given
// source type.
//
// config is the pipeline's already-validated sourceConfig, because whether a
// credential is required at all can depend on it: a filesystem source over a
// public http(s) origin has nothing to authenticate to, and demanding a
// credential there would mean inventing one.
func ValidateSourceCredentials(sourceType string, config, raw json.RawMessage) error {
	if err := refuseEnteredBinding(sourceType, raw); err != nil {
		return err
	}
	switch sourceType {
	case "rest_api":
		return validateRestAPICredentialsShape(raw, false)
	case "sql_database":
		return validateSQLDatabaseCreds(config, raw)
	case "filesystem":
		return validateFilesystemCreds(config, raw)
	case "google_sheets":
		return validateGoogleSheetsCreds(raw)
	case SourceTypeFileUpload:
		return validateFileUploadCreds(raw)
	case SourceTypeDuckDB:
		return validateDuckDBCreds(config, raw)
	default:
		return &ErrInvalidSourceCredentials{Field: "source_type", Msg: fmt.Sprintf("unknown source type: %q", sourceType)}
	}
}

// isEmptyJSON returns true when raw is nil, empty, "{}", or "null".
func isEmptyJSON(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return true
	}
	s := strings.TrimSpace(string(raw))
	return s == "{}" || s == "null"
}

// --- sql_database ---

type incrementalConfig struct {
	CursorPath   string          `json:"cursor_path"`
	InitialValue json.RawMessage `json:"initial_value"`
}

// sqlDatabaseConfig is every key the worker reads from a sql_database
// source_config (pipeline_runner._build_sql_database_source); its schema
// (definition_schema.go) refuses any other.
type sqlDatabaseConfig struct {
	Tables       []string              `json:"tables"`
	TablesConfig []sqlDatabaseTableCfg `json:"tables_config"`
	Backend      json.RawMessage       `json:"backend"`
	ChunkSize    *int64                `json:"chunk_size"`
	sqlDatabaseConnection
}

// sqlDatabaseConnection is the connection without its password, in the
// definition file: with host set, the worker builds the URL from these and
// the credentials' password alone (dlt's ConnectionStringCredentials names).
// Without it, the credentials are a whole connection_string, as before.
type sqlDatabaseConnection struct {
	Host     string `json:"host,omitempty"`
	Port     *int64 `json:"port,omitempty"`
	Database string `json:"database,omitempty"`
	Username string `json:"username,omitempty"`
	SSLMode  string `json:"sslmode,omitempty"`
}

// split reports whether the config names its connection (host and the rest)
// rather than leaving all of it to a connection_string credential.
func (c sqlDatabaseConnection) split() bool {
	return c.Host != "" || c.Port != nil || c.Database != "" || c.Username != "" || c.SSLMode != ""
}

// sqlDatabaseConnectionKeys are the config keys of sqlDatabaseConnection
// that need host beside them.
var sqlDatabaseConnectionKeys = []string{"port", "database", "username", "sslmode"}

// sqlDatabaseHostPattern is one host name, IPv4 or IPv6 address: no
// libpq host list ("a,b" would send the password to b whenever a fails), no
// port, path or socket directory.
const sqlDatabaseHostPattern = `^([A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?)(\.([A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?))*$|^[0-9A-Fa-f:]*:[0-9A-Fa-f:.]*$`

// sqlDatabaseNamePattern keeps control characters out of database and
// username; the worker escapes everything else when it builds the URL.
const sqlDatabaseNamePattern = `^[^\x00-\x1f\x7f]+$`

var (
	sqlDatabaseHostRE = regexp.MustCompile(sqlDatabaseHostPattern)
	sqlDatabaseNameRE = regexp.MustCompile(sqlDatabaseNamePattern)
)

// sqlDatabaseSSLModes are libpq's sslmode values.
var sqlDatabaseSSLModes = []string{"disable", "allow", "prefer", "require", "verify-ca", "verify-full"}

// The sql_database backends the pipeline worker reads rows with (dlt-worker
// from 0.27.0). An absent or null backend means sqlalchemy, permanently: a
// table keeps the column types its first backend gave it, so the meaning of
// "absent" can never move under an existing pipeline. New pipelines are
// created with pyarrow instead (defaultSQLDatabaseBackend).
const (
	SQLDatabaseBackendSQLAlchemy = "sqlalchemy"
	SQLDatabaseBackendPyArrow    = "pyarrow"
)

func validateSQLDatabaseBackend(raw json.RawMessage) error {
	if len(raw) == 0 || strings.TrimSpace(string(raw)) == "null" {
		return nil
	}
	var backend string
	if err := json.Unmarshal(raw, &backend); err != nil ||
		(backend != SQLDatabaseBackendSQLAlchemy && backend != SQLDatabaseBackendPyArrow) {
		return &ErrInvalidSourceConfig{
			Field: "backend",
			Msg:   fmt.Sprintf("sql_database: backend must be %q or %q (or absent, which means %q), not %s", SQLDatabaseBackendSQLAlchemy, SQLDatabaseBackendPyArrow, SQLDatabaseBackendSQLAlchemy, truncateRunes(string(raw), 40)),
		}
	}
	return nil
}

// keepStoredSQLDatabaseBackend applies keepSQLDatabaseBackend to an update
// of a sql_database pipeline; other source types are left alone.
func keepStoredSQLDatabaseBackend(p, existing *Pipeline) error {
	if p.SourceType != "sql_database" || existing.SourceType != "sql_database" {
		return nil
	}
	cfg, err := keepSQLDatabaseBackend(existing.SourceConfig, p.SourceConfig)
	if err != nil {
		return err
	}
	p.SourceConfig = cfg
	return nil
}

// keepSQLDatabaseBackend carries a stored sql_database pipeline's backend
// into an update whose config names none (absent or null). The backend is a
// default the server chose on create, not something the person wrote, so
// re-sending the config without it must not switch the reader; an explicit
// value, "sqlalchemy" included, still does. A stored config without a backend
// stays without one. incoming must already have passed
// validateSQLDatabaseConfig; an unreadable stored config is left alone. When
// the backend is added, the config comes back compacted, its top-level keys in
// sorted order, as in defaultSQLDatabaseBackend.
func keepSQLDatabaseBackend(stored, incoming json.RawMessage) (json.RawMessage, error) {
	if isEmptyJSON(stored) {
		return incoming, nil
	}
	var old map[string]json.RawMessage
	if err := json.Unmarshal(stored, &old); err != nil {
		return incoming, nil
	}
	backend, ok := old["backend"]
	if !ok || strings.TrimSpace(string(backend)) == "null" || validateSQLDatabaseBackend(backend) != nil {
		// Nothing to keep, or a value saved before backends were checked
		// that an explicit save would refuse: not carried over.
		return incoming, nil
	}
	cfg := map[string]json.RawMessage{}
	if !isEmptyJSON(incoming) {
		if err := json.Unmarshal(incoming, &cfg); err != nil {
			return nil, fmt.Errorf("sql_database: decode sourceConfig: %w", err)
		}
	}
	if b, ok := cfg["backend"]; ok && strings.TrimSpace(string(b)) != "null" {
		return incoming, nil
	}
	cfg["backend"] = backend
	return json.Marshal(cfg)
}

// defaultSQLDatabaseBackend gives a new sql_database pipeline the pyarrow
// backend when its config names none. Only creation does this: an existing
// pipeline without one keeps sqlalchemy. raw must already have passed
// validateSQLDatabaseConfig. The values are kept; the config comes back
// compacted, its top-level keys in sorted order.
func defaultSQLDatabaseBackend(raw json.RawMessage) (json.RawMessage, error) {
	cfg := map[string]json.RawMessage{}
	if !isEmptyJSON(raw) {
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return nil, fmt.Errorf("sql_database: decode sourceConfig: %w", err)
		}
	}
	if b, ok := cfg["backend"]; ok && strings.TrimSpace(string(b)) != "null" {
		return raw, nil
	}
	cfg["backend"] = json.RawMessage(`"` + SQLDatabaseBackendPyArrow + `"`)
	return json.Marshal(cfg)
}

type sqlDatabaseTableCfg struct {
	Name        string             `json:"name"`
	Incremental *incrementalConfig `json:"incremental"`
}

func validateSQLDatabaseConfig(raw json.RawMessage) error {
	if isEmptyJSON(raw) {
		return nil // all fields optional
	}
	var cfg sqlDatabaseConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return &ErrInvalidSourceConfig{Field: "source_config", Msg: fmt.Sprintf("sql_database: invalid sourceConfig JSON: %v", err)}
	}
	if err := validateSQLDatabaseBackend(cfg.Backend); err != nil {
		return err
	}
	if err := validateSQLDatabaseConnection(cfg.sqlDatabaseConnection); err != nil {
		return err
	}
	for i, tc := range cfg.TablesConfig {
		if tc.Name == "" {
			return &ErrInvalidSourceConfig{Field: fmt.Sprintf("tables_config[%d].name", i), Msg: fmt.Sprintf("sql_database: tables_config[%d].name is required", i)}
		}
		if tc.Incremental != nil && tc.Incremental.CursorPath == "" {
			return &ErrInvalidSourceConfig{Field: fmt.Sprintf("tables_config[%d].incremental.cursor_path", i), Msg: fmt.Sprintf("sql_database: tables_config[%d].incremental.cursor_path is required when incremental is set", i)}
		}
	}
	return nil
}

// validateSQLDatabaseConnection checks the connection fields of a
// source_config: host is required once any other is set, the rest as the
// schema has them (sqlDatabaseConfigSchema).
func validateSQLDatabaseConnection(c sqlDatabaseConnection) error {
	if !c.split() {
		return nil
	}
	if strings.TrimSpace(c.Host) == "" {
		return &ErrInvalidSourceConfig{Field: "host", Msg: "sql_database: host is required with port, database, username or sslmode"}
	}
	if strings.TrimSpace(c.Username) == "" {
		// The password is sent as this user's; without one, libpq would
		// sign in as whatever the worker's OS user is.
		return &ErrInvalidSourceConfig{Field: "username", Msg: "sql_database: username is required with host"}
	}
	return validateSQLDatabaseConnectionValues(c)
}

// validateSQLDatabaseNames keeps control characters out of database and
// username.
func validateSQLDatabaseNames(c sqlDatabaseConnection) error {
	for _, f := range []struct{ field, v string }{{"database", c.Database}, {"username", c.Username}} {
		if f.v != "" && !sqlDatabaseNameRE.MatchString(f.v) {
			return &ErrInvalidSourceConfig{Field: f.field, Msg: "sql_database: " + f.field + " must not contain control characters"}
		}
	}
	return nil
}

// validateSQLDatabaseConnectionValues checks each connection field's value.
func validateSQLDatabaseConnectionValues(c sqlDatabaseConnection) error {
	if c.Host != "" && !sqlDatabaseHostRE.MatchString(c.Host) {
		return &ErrInvalidSourceConfig{Field: "host", Msg: "sql_database: host must be one host name or IP address, without a port, a path or a second host"}
	}
	if err := validateSQLDatabaseNames(c); err != nil {
		return err
	}
	if c.Port != nil && (*c.Port < 1 || *c.Port > 65535) {
		return &ErrInvalidSourceConfig{Field: "port", Msg: "sql_database: port must be between 1 and 65535"}
	}
	if c.SSLMode != "" && !slices.Contains(sqlDatabaseSSLModes, c.SSLMode) {
		return &ErrInvalidSourceConfig{Field: "sslmode", Msg: "sql_database: sslmode must be one of " + strings.Join(sqlDatabaseSSLModes, ", ")}
	}
	return nil
}

type sqlDatabaseCreds struct {
	ConnectionString *string `json:"connection_string"`
	Password         string  `json:"password"`
}

// validateSQLDatabaseCreds checks the credentials against the config's form:
// a config that names its host takes the password alone, one that does not
// a whole connection_string. Never both, so what a run connects to is never
// a guess between the two.
func validateSQLDatabaseCreds(config, raw json.RawMessage) error {
	var cfg sqlDatabaseConfig
	_ = unmarshalConfig(config, &cfg) // validated before; unreadable is the legacy form
	split := cfg.split()
	if isEmptyJSON(raw) {
		if split {
			return &ErrInvalidSourceCredentials{Field: "password", Msg: "sql_database: password is required"}
		}
		return &ErrInvalidSourceCredentials{Field: "source_credentials", Msg: "sql_database: sourceCredentials is required"}
	}
	var creds sqlDatabaseCreds
	if err := json.Unmarshal(raw, &creds); err != nil {
		return &ErrInvalidSourceCredentials{Field: "source_credentials", Msg: fmt.Sprintf("sql_database: invalid sourceCredentials JSON: %v", err)}
	}
	if split {
		return validateSQLDatabasePassword(raw, creds)
	}
	if creds.Password != "" {
		return &ErrInvalidSourceCredentials{Field: "password", Msg: "sql_database: a password alone needs host in source_config; without it give the whole connection_string"}
	}
	if creds.ConnectionString == nil || *creds.ConnectionString == "" {
		return &ErrInvalidSourceCredentials{Field: "connection_string", Msg: "sql_database: connection_string is required (or set host in source_config and give the password alone)"}
	}
	return validateSQLDatabaseDialect(*creds.ConnectionString)
}

// validateSQLDatabasePassword checks split-form credentials: the password
// and nothing else.
func validateSQLDatabasePassword(raw json.RawMessage, creds sqlDatabaseCreds) error {
	if err := passwordAlone(raw); err != nil {
		return err
	}
	if creds.ConnectionString != nil {
		return &ErrInvalidSourceCredentials{Field: "connection_string", Msg: "sql_database: with host in source_config the credentials are the password alone; leave connection_string out (or drop host, port, database, username and sslmode from source_config to use one)"}
	}
	if creds.Password == "" {
		return &ErrInvalidSourceCredentials{Field: "password", Msg: "sql_database: password is required"}
	}
	return nil
}

// passwordAlone refuses every credentials key but password in the split
// form: where the password is sent is source_config's, bound and shown, so
// nothing beside it may name a host, port or sslmode of its own.
func passwordAlone(raw json.RawMessage) error {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return &ErrInvalidSourceCredentials{Field: "source_credentials", Msg: fmt.Sprintf("sql_database: invalid sourceCredentials JSON: %v", err)}
	}
	for _, k := range sortedKeys(m) {
		if k != "password" && k != "connection_string" {
			return &ErrInvalidSourceCredentials{Field: k, Msg: fmt.Sprintf("sql_database: with host in source_config the credentials are the password alone; %s belongs in source_config, if anywhere", k)}
		}
	}
	return nil
}

// validateSQLDatabaseDialect rejects connection strings for database engines
// the dlt-worker cannot reach, at save time instead of as a runtime crash on
// the box. The allowlist mirrors the drivers installed in the dlt-worker
// image (its pyproject.toml: psycopg only, i.e. PostgreSQL) — the same
// cross-repo parity contract as the source-credentials shapes: adding a
// driver to the worker means extending this list in the same change, and
// teaching the pipeline-draft system prompt (llm/drafter.go) the new engine.
func validateSQLDatabaseDialect(connectionString string) error {
	scheme, _, ok := strings.Cut(connectionString, "://")
	if !ok {
		return &ErrInvalidSourceCredentials{
			Field: "connection_string",
			Msg:   "sql_database: connection_string must be a SQLAlchemy URL like postgresql://user:password@host:5432/dbname",
		}
	}
	dialect, driver, _ := strings.Cut(strings.ToLower(scheme), "+")
	if dialect != "postgres" && dialect != "postgresql" {
		msg := fmt.Sprintf("sql_database: only PostgreSQL is supported (the worker has no %q driver); the connection string must start with postgresql://", dialect)
		if dialect == "mysql" {
			msg += `; for MySQL use the "duckdb" source type instead`
		}
		return &ErrInvalidSourceCredentials{
			Field: "connection_string",
			Msg:   msg,
		}
	}
	// The worker ships psycopg (v3) only; any other explicit driver
	// (psycopg2, asyncpg, pg8000, ...) fails on the box with a missing module.
	if driver != "" && driver != "psycopg" {
		return &ErrInvalidSourceCredentials{
			Field: "connection_string",
			Msg:   fmt.Sprintf("sql_database: driver %q is not installed on the worker; use postgresql:// (or postgresql+psycopg://)", driver),
		}
	}
	return nil
}

// --- filesystem ---

type filesystemConfig struct {
	BucketURL string `json:"bucket_url"`
	FileGlob  string `json:"file_glob"`
}

func validateFilesystemConfig(raw json.RawMessage) error {
	if isEmptyJSON(raw) {
		return &ErrInvalidSourceConfig{Field: "source_config", Msg: "filesystem: sourceConfig is required"}
	}
	var cfg filesystemConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return &ErrInvalidSourceConfig{Field: "source_config", Msg: fmt.Sprintf("filesystem: invalid sourceConfig JSON: %v", err)}
	}
	if cfg.BucketURL == "" {
		return &ErrInvalidSourceConfig{Field: "bucket_url", Msg: "filesystem: bucket_url is required"}
	}
	if err := validateFileGlob("file_glob", cfg.FileGlob); err != nil {
		return err
	}
	var withTables struct {
		Tables []filesystemTable `json:"tables"`
	}
	if err := json.Unmarshal(raw, &withTables); err != nil {
		return &ErrInvalidSourceConfig{Field: "tables", Msg: fmt.Sprintf("filesystem: invalid tables: %v", err)}
	}
	for i, t := range withTables.Tables {
		if err := validateFileGlob(fmt.Sprintf("tables[%d].file_glob", i), t.FileGlob); err != nil {
			return err
		}
	}
	return validateBucketURL(cfg.BucketURL)
}

// validateFileGlob refuses a glob that leaves bucket_url: dlt joins the glob
// onto it with posixpath.join, so a glob that starts with "/" replaces the
// bucket and prefix outright, and the source's credentials are used on
// another bucket. dlt-worker refuses the same globs (pipeline_runner
// _check_file_glob) for a definition that reaches it by git.
func validateFileGlob(field, glob string) error {
	bad := strings.HasPrefix(glob, "/") || strings.Contains(glob, "://")
	for _, seg := range strings.Split(glob, "/") {
		bad = bad || seg == ".."
	}
	if bad {
		return &ErrInvalidSourceConfig{Field: field, Msg: "filesystem: " + field + " must be relative to bucket_url: no leading /, no .. and no URL"}
	}
	return nil
}

// bucketURLSchemes are the object stores a filesystem source may read. Not
// file:// or a bare path: the worker would read its own container's files
// (its credentials and the workspace's checkouts among them), nor any other
// fsspec protocol nobody has a form for.
var bucketURLSchemes = map[string]bool{
	"s3": true, "s3a": true, "r2": true, "gs": true, "gcs": true,
	"az": true, "abfs": true, "abfss": true, "http": true, "https": true,
}

// validateBucketURL refuses a bucket_url outside bucketURLSchemes, and an
// http(s) one that addresses the workspace's own network.
func validateBucketURL(bucketURL string) error {
	scheme, _, ok := strings.Cut(bucketURL, "://")
	scheme = strings.ToLower(scheme)
	if !ok || !bucketURLSchemes[scheme] {
		return &ErrInvalidSourceConfig{Field: "bucket_url", Msg: "filesystem: bucket_url must be an object-store URL (s3://, gs://, az://, r2:// …) or a public http(s) URL"}
	}
	if (scheme == "http" || scheme == "https") && !isPublicHTTPURL(bucketURL) {
		return &ErrInvalidSourceConfig{Field: "bucket_url", Msg: "filesystem: an http(s) bucket_url must name a public host, not an address inside the workspace's own network"}
	}
	return nil
}

type filesystemCreds struct {
	AccessKeyID     string `json:"access_key_id"`
	SecretAccessKey string `json:"secret_access_key"`
	EndpointURL     string `json:"endpoint_url"`
	Region          string `json:"region"`
}

// filesystemTable maps one warehouse table to the file(s) it is read from,
// relative to the source's bucket_url. Part of the dlt-worker contract
// (worker ≥0.0.6): each entry becomes a (filesystem | read_<format>) resource.
type filesystemTable struct {
	Name     string `json:"name"`
	FileGlob string `json:"file_glob,omitempty"`
	// Files names the objects to read instead of matching them. Required
	// when bucket_url is http(s): a public object store serves by key and
	// will not list a directory, so there is nothing to glob against.
	Files []string `json:"files,omitempty"`
}

// isPublicBucketURL reports whether a filesystem sourceConfig reads over an
// unauthenticated http(s) origin rather than an object-store bucket.
func isPublicBucketURL(config json.RawMessage) bool {
	if isEmptyJSON(config) {
		return false
	}
	var cfg filesystemConfig
	if err := json.Unmarshal(config, &cfg); err != nil {
		return false
	}
	lower := strings.ToLower(cfg.BucketURL)
	return strings.HasPrefix(lower, "http://") || strings.HasPrefix(lower, "https://")
}

func validateFilesystemCreds(config, raw json.RawMessage) error {
	// A public origin serves the objects to anyone; there is no credential
	// to check and none is accepted.
	if isPublicBucketURL(config) {
		return nil
	}
	if isEmptyJSON(raw) {
		return &ErrInvalidSourceCredentials{Field: "source_credentials", Msg: "filesystem: sourceCredentials is required"}
	}
	var creds filesystemCreds
	if err := json.Unmarshal(raw, &creds); err != nil {
		return &ErrInvalidSourceCredentials{Field: "source_credentials", Msg: fmt.Sprintf("filesystem: invalid sourceCredentials JSON: %v", err)}
	}
	if creds.AccessKeyID == "" {
		return &ErrInvalidSourceCredentials{Field: "access_key_id", Msg: "filesystem: access_key_id is required"}
	}
	if creds.SecretAccessKey == "" {
		return &ErrInvalidSourceCredentials{Field: "secret_access_key", Msg: "filesystem: secret_access_key is required"}
	}
	return nil
}

// --- google_sheets ---

type googleSheetsConfig struct {
	SpreadsheetURLOrID string   `json:"spreadsheet_url_or_id"`
	RangeNames         []string `json:"range_names"`
}

func validateGoogleSheetsConfig(raw json.RawMessage) error {
	if isEmptyJSON(raw) {
		return &ErrInvalidSourceConfig{Field: "source_config", Msg: "google_sheets: sourceConfig is required"}
	}
	var cfg googleSheetsConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return &ErrInvalidSourceConfig{Field: "source_config", Msg: fmt.Sprintf("google_sheets: invalid sourceConfig JSON: %v", err)}
	}
	if cfg.SpreadsheetURLOrID == "" {
		return &ErrInvalidSourceConfig{Field: "spreadsheet_url_or_id", Msg: "google_sheets: spreadsheet_url_or_id is required"}
	}
	for i, r := range cfg.RangeNames {
		if strings.TrimSpace(r) == "" {
			return &ErrInvalidSourceConfig{Field: fmt.Sprintf("range_names[%d]", i), Msg: fmt.Sprintf("google_sheets: range_names[%d] must not be empty", i)}
		}
	}
	return nil
}

// --- file_upload ---

// SourceTypeFileUpload is the managed file-drop source: the customer uploads
// CSV/Parquet/JSONL files through the Console into their own bucket under
// uploads/<pipeline_id>/, and the platform serves the pipeline to the
// dlt-worker as a regular "filesystem" source with server-injected bucket URL
// and credentials (see PipelineService.GetEnabledPipelines). Customers never
// see or supply S3 credentials for this type.
const SourceTypeFileUpload = "file_upload"

// fileUploadConfig is the stored source_config for file_upload pipelines.
// The files list is platform-managed: FileDropService.Upload/Delete maintain
// it, one entry per uploaded object.
type fileUploadConfig struct {
	Files []UploadedFile `json:"files,omitempty"`
}

// UploadedFile is one file dropped into a file_upload pipeline's prefix.
// Name is the warehouse table the file loads into (derived from the
// filename); File is the object name relative to the pipeline's prefix.
type UploadedFile struct {
	Name       string `json:"name"`
	File       string `json:"file"`
	SizeBytes  int64  `json:"size_bytes,omitempty"`
	UploadedAt string `json:"uploaded_at,omitempty"`
	// Missing is set by FileDropService.List when the recorded object is no
	// longer in the bucket (removed out-of-band, or a differently-named
	// re-upload left this table's glob matching nothing). It is a transient
	// view flag — json:"-" keeps it out of the stored source_config — that the
	// Console surfaces so a table loading 0 rows is never a silent dead end.
	Missing bool `json:"-"`
}

func validateFileUploadConfig(raw json.RawMessage) error {
	if isEmptyJSON(raw) {
		return nil // files are added after creation via FileDropService
	}
	var cfg fileUploadConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return &ErrInvalidSourceConfig{Field: "source_config", Msg: fmt.Sprintf("file_upload: invalid sourceConfig JSON: %v", err)}
	}
	for i, f := range cfg.Files {
		if f.Name == "" {
			return &ErrInvalidSourceConfig{Field: fmt.Sprintf("files[%d].name", i), Msg: fmt.Sprintf("file_upload: files[%d].name is required", i)}
		}
		if err := ValidateUploadFilename(f.File); err != nil {
			return &ErrInvalidSourceConfig{Field: fmt.Sprintf("files[%d].file", i), Msg: fmt.Sprintf("file_upload: files[%d].file: %v", i, err)}
		}
	}
	return nil
}

// googleSheetsCreds carries the customer's Google Sheets credentials. Exactly
// one of two methods must be present:
//
//   - service_account_key: the GCP service-account key JSON (the file
//     downloaded from the Google Cloud console). The spreadsheet must be shared
//     read-only with the key's client_email. The advanced/automation path.
//   - oauth: a delegated-user grant from the "Sign in with Google" flow. The
//     easy path for ordinary users — no JSON, no manual sharing.
type googleSheetsCreds struct {
	ServiceAccountKey json.RawMessage        `json:"service_account_key,omitempty"`
	OAuth             *googleOAuthCredential `json:"oauth,omitempty"`
}

// googleOAuthCredential is the delegated-user Google OAuth credential shared by
// every Google-backed source type: google_sheets, and duckdb with the gdrive
// extension. Only the envelope differs — google_sheets carries it as the
// "oauth" member of googleSheetsCreds, duckdb as the "oauth" member of
// duckdbCreds — which is what lets one set of helpers serve both.
// It takes several shapes across its lifecycle:
//
//   - Console input (create/update): either GrantID — a reference to a
//     short-lived server-side grant minted by the /oauth/google/callback flow,
//     which PipelineService swaps for the stored RefreshToken before
//     persisting so the refresh token never travels through the browser — or
//     ConnectionID, a reference to a workspace-level Connection (the "connect
//     Google once" entity) that stays a reference at rest.
//   - Stored (encrypted at rest): RefreshToken (+ Email for display, + ClientID
//     recording which of the customer's OAuth apps minted the token), OR just
//     ConnectionID for connection-referencing pipelines.
//   - Served to the worker: RefreshToken plus ClientID/ClientSecret, resolved
//     per customer from their own OAuth app (OAuthClientStore) — and, for
//     ConnectionID rows, the refresh token resolved from the Connection first —
//     by GetEnabledPipelines and by the mirror's .age render. The served shape
//     is identical for both storage forms, so the worker never learns which
//     one a pipeline uses. For duckdb/gdrive the served form is not this
//     struct at all: the extension authenticates through a DuckDB secret, so
//     injectGoogleOAuthClient flattens it into duckdbCreds.Secret and drops
//     the oauth member entirely.
//
// ClientID is stored but ClientSecret never is. Storing the id is what lets a
// stale connection be reported rather than merely failing: a refresh token is
// only refreshable by the client it was issued to, so once the customer swaps
// their Google app every earlier token is dead, and comparing the stored id
// against the current one is the only way to know that before the run.
type googleOAuthCredential struct {
	GrantID      string `json:"grant_id,omitempty"`
	ConnectionID string `json:"connection_id,omitempty"`
	RefreshToken string `json:"refresh_token,omitempty"`
	Email        string `json:"email,omitempty"`
	ClientID     string `json:"client_id,omitempty"`
	ClientSecret string `json:"client_secret,omitempty"`
}

type googleServiceAccountKey struct {
	ClientEmail string `json:"client_email"`
	PrivateKey  string `json:"private_key"`
}

func validateGoogleSheetsCreds(raw json.RawMessage) error {
	if isEmptyJSON(raw) {
		return &ErrInvalidSourceCredentials{Field: "source_credentials", Msg: "google_sheets: sourceCredentials is required"}
	}
	var creds googleSheetsCreds
	if err := json.Unmarshal(raw, &creds); err != nil {
		return &ErrInvalidSourceCredentials{Field: "source_credentials", Msg: fmt.Sprintf("google_sheets: invalid sourceCredentials JSON: %v", err)}
	}
	hasSA := !isEmptyJSON(creds.ServiceAccountKey)
	hasOAuth := creds.OAuth != nil
	switch {
	case hasSA && hasOAuth:
		return &ErrInvalidSourceCredentials{Field: "source_credentials", Msg: "google_sheets: provide either service_account_key or oauth, not both"}
	case hasOAuth:
		return validateGoogleOAuth("google_sheets", creds.OAuth)
	case hasSA:
		return validateGoogleSheetsServiceAccount(creds.ServiceAccountKey)
	default:
		return &ErrInvalidSourceCredentials{Field: "source_credentials", Msg: "google_sheets: service_account_key or oauth is required"}
	}
}

// validateGoogleOAuth accepts any shape the Console/store can present:
// a grant_id (one-shot Sign in with Google), a connection_id (workspace-level
// Google connection), or a refresh_token (already-stored form).
func validateGoogleOAuth(sourceType string, o *googleOAuthCredential) error {
	if o.GrantID == "" && o.ConnectionID == "" && o.RefreshToken == "" {
		return &ErrInvalidSourceCredentials{Field: "oauth", Msg: sourceType + ": oauth requires grant_id (from Sign in with Google), connection_id, or refresh_token"}
	}
	return nil
}

func validateGoogleSheetsServiceAccount(serviceAccountKey json.RawMessage) error {
	// Accept the key either as the JSON object itself or as a JSON-encoded string.
	keyRaw := serviceAccountKey
	var keyStr string
	if err := json.Unmarshal(keyRaw, &keyStr); err == nil {
		keyRaw = json.RawMessage(keyStr)
	}
	var key googleServiceAccountKey
	if err := json.Unmarshal(keyRaw, &key); err != nil {
		return &ErrInvalidSourceCredentials{Field: "service_account_key", Msg: fmt.Sprintf("google_sheets: service_account_key must be a service-account key JSON object: %v", err)}
	}
	if key.ClientEmail == "" {
		return &ErrInvalidSourceCredentials{Field: "service_account_key", Msg: "google_sheets: service_account_key is missing client_email"}
	}
	if key.PrivateKey == "" {
		return &ErrInvalidSourceCredentials{Field: "service_account_key", Msg: "google_sheets: service_account_key is missing private_key"}
	}
	return nil
}

// isGoogleOAuthSourceType reports whether a source type's credentials can
// carry a Google delegated-user OAuth credential. THE registration point for
// a Google-backed source: everything else in this file dispatches through it.
//
// duckdb qualifies only by loading the gdrive extension, but the extension
// list lives in source_config, which the serve and render paths do not carry.
// They do not need it: validateDuckDBCreds refuses an oauth block on a config
// that does not load gdrive, so a stored duckdb credential with one is already
// known to be a Drive pipeline.
func isGoogleOAuthSourceType(sourceType string) bool {
	switch sourceType {
	case "google_sheets", "duckdb":
		return true
	}
	return false
}

// googleScopeRequired returns the Google scope a source type needs on top of
// the base consent, or "" when the base consent (sign-in + Sheets) already
// covers it.
//
// duckdb here means "loads gdrive": validateDuckDBOAuth refuses an oauth
// member on a config that does not, which is what lets this — like the serve
// and render paths — answer without carrying source_config around.
func googleScopeRequired(sourceType string) string {
	if sourceType == "duckdb" {
		return core.GoogleDriveFileScope
	}
	return ""
}

// parseGoogleOAuth reads the Google OAuth credential out of whichever envelope
// sourceType uses, or returns (nil, false) when the type is not Google-backed
// or the credential carries no oauth member (a service-account google_sheets
// credential, or a duckdb one authenticating some other way).
func parseGoogleOAuth(sourceType string, raw json.RawMessage) (*googleOAuthCredential, bool) {
	if !isGoogleOAuthSourceType(sourceType) || isEmptyJSON(raw) {
		return nil, false
	}
	// Both envelopes name the member "oauth" and give it the same shape, so
	// one anonymous struct reads either without knowing which it has.
	var env struct {
		OAuth *googleOAuthCredential `json:"oauth"`
	}
	if err := json.Unmarshal(raw, &env); err != nil || env.OAuth == nil {
		return nil, false
	}
	return env.OAuth, true
}

// storeGoogleOAuth writes o back into raw's envelope, preserving every sibling
// field. It merges rather than rebuilds because a duckdb credential carries
// attach_params and its own secret keys beside the oauth member, and a
// google_sheets one can carry a service-account key: rebuilding from scratch
// would serve the pipeline with the rest of its credentials silently stripped.
func storeGoogleOAuth(sourceType string, raw json.RawMessage, o *googleOAuthCredential) (json.RawMessage, error) {
	if !isGoogleOAuthSourceType(sourceType) {
		return nil, fmt.Errorf("source type %q carries no google oauth credential", sourceType)
	}
	env := map[string]json.RawMessage{}
	if !isEmptyJSON(raw) {
		if err := json.Unmarshal(raw, &env); err != nil {
			return nil, fmt.Errorf("parse credentials: %w", err)
		}
	}
	encoded, err := json.Marshal(o)
	if err != nil {
		return nil, err
	}
	env["oauth"] = encoded
	return json.Marshal(env)
}

// googleGrantID returns the OAuth grant_id carried by a Google-backed
// pipeline's credentials, or ("", false) when the pipeline carries no
// oauth.grant_id (service-account or already-swapped creds).
func googleGrantID(sourceType string, raw json.RawMessage) (string, bool) {
	o, ok := parseGoogleOAuth(sourceType, raw)
	if !ok || o.GrantID == "" {
		return "", false
	}
	return o.GrantID, true
}

// googleConnectionRef returns the workspace Connection referenced by a
// Google-backed pipeline's credentials, or ("", false) when it carries no
// oauth.connection_id or already embeds a refresh token (embedded wins: it is
// the resolved form).
func googleConnectionRef(sourceType string, raw json.RawMessage) (string, bool) {
	o, ok := parseGoogleOAuth(sourceType, raw)
	if !ok || o.ConnectionID == "" || o.RefreshToken != "" {
		return "", false
	}
	return o.ConnectionID, true
}

// CredentialConnectionRef is the workspace connection a Google-backed
// pipeline's credentials reference (oauth.connection_id), or "": the form a
// connection takes in Pipeline.SourceCredentials, which is the API's input
// shape and the one every reader of the credentials reads. The store writes
// it into pipelines.connection_id with every write of the credentials; what
// it reads back is the column's, never a copy releases up to 0.66 kept in
// the stored credentials (CredentialsWithConnection).
func CredentialConnectionRef(sourceType string, creds json.RawMessage) string {
	id, _ := googleConnectionRef(sourceType, creds)
	return id
}

// CredentialsWithConnection is a pipeline's credentials as the store reads
// them: creds as stored, with the connection reference taken from
// pipelines.connection_id (connectionID, "" for none), the source of truth
// for which connection a pipeline uses. The stored credentials'
// oauth.connection_id, a copy releases up to 0.66 wrote (StoredCredentials
// writes none), is never read here, so a row without it or with a stale one
// (naming a connection deleted since) reads as its column says:
//
//   - a connection: the oauth member is {"connection_id": connectionID},
//     the shape a save of the reference stores (attachConnection), and the
//     credentials are returned byte for byte when they already say so;
//   - none: an oauth member that is a bare connection reference is dropped,
//     siblings kept; any other oauth member (an embedded refresh token, a
//     service-account key) is the pipeline's own credential and stays.
//
// Not a Google-backed source type, or credentials that are not a JSON
// object: creds unchanged.
func CredentialsWithConnection(sourceType string, creds json.RawMessage, connectionID string) json.RawMessage {
	if !isGoogleOAuthSourceType(sourceType) {
		return creds
	}
	current, isRef := googleConnectionRef(sourceType, creds)
	if connectionID == "" {
		if !isRef {
			return creds
		}
		return withOAuthMember(creds, nil)
	}
	if isRef && current == connectionID {
		return creds
	}
	ref, err := json.Marshal(&googleOAuthCredential{ConnectionID: connectionID})
	if err != nil {
		return creds
	}
	return withOAuthMember(creds, ref)
}

// StoredCredentials is a pipeline's credentials as the store writes them:
// creds without an oauth member that is a bare connection reference, which
// pipelines.connection_id holds instead (the store writes the column from
// CredentialConnectionRef of creds before it strips them). A read puts the
// reference back from the column (CredentialsWithConnection). Releases up
// to 0.66 wrote it into the credentials too; since 0.67 it is not written,
// and a write strips it from a row that still has it.
func StoredCredentials(sourceType string, creds json.RawMessage) json.RawMessage {
	if _, isRef := googleConnectionRef(sourceType, creds); !isRef {
		return creds
	}
	return withOAuthMember(creds, nil)
}

// withOAuthMember is creds with its oauth member replaced by member, or
// dropped for nil, siblings kept; creds unchanged when they are not a JSON
// object.
func withOAuthMember(creds, member json.RawMessage) json.RawMessage {
	env := map[string]json.RawMessage{}
	if !isEmptyJSON(creds) {
		if err := json.Unmarshal(creds, &env); err != nil {
			return creds
		}
	}
	if member == nil {
		delete(env, "oauth")
	} else {
		env["oauth"] = member
	}
	out, err := json.Marshal(env)
	if err != nil {
		return creds
	}
	return out
}

// HasCredentials reports whether the pipeline has stored source credentials.
// Lets the editor distinguish "keep existing" from "there is nothing to keep".
func (p *Pipeline) HasCredentials() bool {
	return !isEmptyJSON(p.SourceCredentials)
}

// storedGoogleOAuthCreds builds the persisted credential JSON for an OAuth
// grant: the refresh token, the granting email (for display), and the customer
// OAuth client that minted it — merged into whatever envelope the pipeline
// already carries.
func storedGoogleOAuthCreds(sourceType string, raw json.RawMessage, refreshToken, email, clientID string) (json.RawMessage, error) {
	return storeGoogleOAuth(sourceType, raw, &googleOAuthCredential{
		RefreshToken: refreshToken,
		Email:        email,
		ClientID:     clientID,
	})
}

// googleOAuthClientID returns the OAuth client id a stored Google credential
// was minted with, and whether the credential is an OAuth one at all.
// An OAuth credential with no recorded id is reported as ("", true): that is a
// legacy row from when one shared app served every customer, and it is exactly
// as stale as one naming a different app.
func googleOAuthClientID(sourceType string, raw json.RawMessage) (string, bool) {
	o, ok := parseGoogleOAuth(sourceType, raw)
	if !ok || o.RefreshToken == "" {
		return "", false
	}
	return o.ClientID, true
}

// serveGoogleOAuthCredential renders a credential for the worker on the paths
// where the customer's client pair could not be added. For google_sheets the
// stored shape already is the served shape, so it passes through untouched.
// A duckdb credential must still be flattened into the secret the gdrive
// extension reads: handing the worker an oauth member it knows nothing about
// would fail the run as "no credentials at all" rather than as the Google
// auth failure it actually is.
func serveGoogleOAuthCredential(sourceType string, raw json.RawMessage) json.RawMessage {
	if sourceType != "duckdb" {
		return raw
	}
	o, ok := parseGoogleOAuth(sourceType, raw)
	if !ok {
		return raw
	}
	rendered, err := renderDuckDBGoogleSecret(raw, o)
	if err != nil {
		return raw
	}
	return rendered
}

// injectGoogleOAuthClient renders a stored Google OAuth credential into the
// shape its worker actually consumes, adding the customer's
// client_id/client_secret so access tokens can be refreshed.
//
// It returns (raw, false) unchanged when the pipeline carries no OAuth
// credential, or when the stored credential was minted by a different client
// than the one passed — refreshing that token would fail at Google, and
// shipping a credential that pairs one app's secret with another app's refresh
// token only turns a clear "reconnect" into an opaque run failure.
func injectGoogleOAuthClient(sourceType string, raw json.RawMessage, clientID, clientSecret string) (json.RawMessage, bool) {
	o, ok := parseGoogleOAuth(sourceType, raw)
	if !ok || o.RefreshToken == "" || o.ClientID != clientID {
		return raw, false
	}
	o.ClientSecret = clientSecret
	var (
		rendered json.RawMessage
		err      error
	)
	if sourceType == "duckdb" {
		rendered, err = renderDuckDBGoogleSecret(raw, o)
	} else {
		rendered, err = storeGoogleOAuth(sourceType, raw, o)
	}
	if err != nil {
		return raw, false
	}
	return rendered, true
}

// validateFileUploadCreds rejects any credentials: the platform injects the
// customer's own storage credentials when serving the pipeline to the worker.
func validateFileUploadCreds(raw json.RawMessage) error {
	if isEmptyJSON(raw) {
		return nil
	}
	return &ErrInvalidSourceCredentials{Field: "source_credentials", Msg: "file_upload: credentials are managed by the platform; leave empty"}
}

// --- duckdb ---

// SourceTypeDuckDB is the DuckDB-extension source: the dlt-worker opens a
// bounded in-memory DuckDB, LOADs the configured extension(s), optionally ATTACHes the
// external system read-only as "src", and streams each configured table's
// query into the normal load path — so any system a DuckDB extension can
// read becomes an EL source without a driver of its own. The extension is
// the extractor only; landing in Iceberg stays dlt's job.
const SourceTypeDuckDB = "duckdb"

// duckdbExtensionAllowlist mirrors SUPPORTED_DUCKDB_EXTENSIONS in the
// dlt-worker (duckdb_source.py) — the set its image bakes at build time.
// The same cross-repo parity contract as validateSQLDatabaseDialect: adding
// an extension to the worker's baked set means extending this list and the
// pipeline-draft capability prompt (llm/drafter.go) in the same change.
var duckdbExtensionAllowlist = map[string]bool{
	// Databases (ATTACH-style).
	"mysql": true,
	"mssql": true,
	// Document/file readers (table-function style; no attach template —
	// read_pdf/read_pdf_tables, read_html/read_xml/html_extract_tables).
	"pdf":    true,
	"webbed": true,
	// Google Drive virtual filesystem (gdrive:// paths for the readers,
	// native Sheets via read_csv). Query-only; auth via secret
	// {PROVIDER: config, REFRESH_TOKEN, CLIENT_ID, CLIENT_SECRET}. A
	// filesystem and nothing more: reading a PDF in Drive is
	// extensions: ["gdrive", "pdf"], since DuckDB autoloads no community
	// extension's functions.
	"gdrive": true,
	// The transport for http(s) and object-store reads: the worker loads it
	// for every duckdb source (nothing autoloads there). Allowlisted too so a
	// query-only pipeline may read remote csv/parquet/json directly.
	"httpfs": true,
}

// duckdbIdentRe matches the names the worker interpolates into SQL (the
// extension in LOAD/ATTACH, a table's cursor column in a WHERE clause) —
// bare identifiers only, everything else is refused at save time.
var duckdbIdentRe = regexp.MustCompile(`^[a-z0-9_]+$`)

// duckdbPlaceholderRe matches the {placeholder}s in an attach template that
// attach_params must fill at run time.
var duckdbPlaceholderRe = regexp.MustCompile(`\{([A-Za-z0-9_]+)\}`)

type duckdbConfig struct {
	// Extension is the single-extension form, and stays the common one: a
	// MySQL database, a PDF at a URL, a web page.
	Extension string `json:"extension"`
	// Extensions is the plural form, for a source whose reader has to run
	// over another extension's filesystem — a PDF *in* Google Drive needs
	// ["gdrive", "pdf"], because DuckDB autoloads no community extension's
	// functions and the worker loads exactly what this names. Ordered: the
	// first is what ATTACH names as its TYPE and what a CREATE SECRET
	// defaults to. Exactly one of the two forms, never both.
	Extensions []string      `json:"extensions"`
	Attach     string        `json:"attach"`
	Tables     []duckdbTable `json:"tables"`
}

// loadList resolves the two forms into the LOAD list the worker will use, or
// names why it cannot. Every caller that asks "which extension is this?" goes
// through here, so a plural config is never read as an extension-less one.
func (c duckdbConfig) loadList() ([]string, error) {
	if c.Extension != "" && len(c.Extensions) > 0 {
		return nil, &ErrInvalidSourceConfig{Field: "extensions", Msg: "duckdb: set extension or extensions, not both"}
	}
	names := c.Extensions
	if c.Extension != "" {
		names = []string{c.Extension}
	}
	if len(names) == 0 {
		return nil, &ErrInvalidSourceConfig{Field: "extension", Msg: "duckdb: extension is required"}
	}
	out := make([]string, 0, len(names))
	seen := map[string]bool{}
	for _, name := range names {
		if !duckdbIdentRe.MatchString(name) {
			return nil, &ErrInvalidSourceConfig{Field: "extension", Msg: fmt.Sprintf("duckdb: invalid extension name %q", name)}
		}
		if !duckdbExtensionAllowlist[name] {
			return nil, &ErrInvalidSourceConfig{Field: "extension", Msg: fmt.Sprintf("duckdb: extension %q is not supported; supported: %s", name, strings.Join(duckdbSupportedExtensions(), ", "))}
		}
		if !seen[name] {
			seen[name] = true
			out = append(out, name)
		}
	}
	return out, nil
}

// hasExtension reports whether the config loads a given extension, in either
// form. Used where the *presence* of one decides something — gdrive deciding
// that a Google credential belongs here.
func (c duckdbConfig) hasExtension(name string) bool {
	if c.Extension == name {
		return true
	}
	for _, e := range c.Extensions {
		if e == name {
			return true
		}
	}
	return false
}

type duckdbTable struct {
	Name         string          `json:"name"`
	Query        string          `json:"query"`
	CursorColumn string          `json:"cursor_column"`
	InitialValue json.RawMessage `json:"initial_value"`
	PrimaryKey   string          `json:"primary_key"`
}

func validateDuckDBConfig(raw json.RawMessage) error {
	if isEmptyJSON(raw) {
		return &ErrInvalidSourceConfig{Field: "source_config", Msg: "duckdb: sourceConfig is required"}
	}
	var cfg duckdbConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return &ErrInvalidSourceConfig{Field: "source_config", Msg: fmt.Sprintf("duckdb: invalid sourceConfig JSON: %v", err)}
	}
	if _, err := cfg.loadList(); err != nil {
		return err
	}
	if len(cfg.Tables) == 0 {
		return &ErrInvalidSourceConfig{Field: "tables", Msg: "duckdb: tables must have at least one entry"}
	}
	return validateDuckDBTables(cfg.Attach, cfg.Tables)
}

func validateDuckDBTables(attach string, tables []duckdbTable) error {
	for i, tbl := range tables {
		if tbl.Name == "" {
			return &ErrInvalidSourceConfig{Field: fmt.Sprintf("tables[%d].name", i), Msg: fmt.Sprintf("duckdb: tables[%d].name is required", i)}
		}
		if attach == "" && tbl.Query == "" {
			return &ErrInvalidSourceConfig{Field: fmt.Sprintf("tables[%d].query", i), Msg: fmt.Sprintf("duckdb: tables[%d].query is required when no attach template is set", i)}
		}
		if head := duckdbQueryHead(tbl.Query); duckdbWriteHeads[head] {
			return &ErrInvalidSourceConfig{Field: fmt.Sprintf("tables[%d].query", i), Msg: fmt.Sprintf("duckdb: tables[%d].query must be a read (SELECT, WITH, FROM, VALUES, PIVOT, ...), not %s", i, head)}
		}
		if tbl.CursorColumn != "" && !duckdbIdentRe.MatchString(strings.ToLower(tbl.CursorColumn)) {
			return &ErrInvalidSourceConfig{Field: fmt.Sprintf("tables[%d].cursor_column", i), Msg: fmt.Sprintf("duckdb: tables[%d].cursor_column %q is not a plain column name", i, tbl.CursorColumn)}
		}
	}
	return nil
}

// duckdbWriteHeads are statement keywords that never begin a read. A
// duckdb-source query starting with one is refused at save. This is early
// feedback, not the judge: the worker parses every query with DuckDB itself
// and refuses anything but one read before it opens a connection, which also
// covers a pipeline file committed straight to the repository. So the list
// only has to be right about what it names; a read is never refused here.
// Neither check is the security boundary: that is the database user the
// pipeline connects as (README, "The duckdb source's query").
var duckdbWriteHeads = map[string]bool{
	"INSERT": true, "UPDATE": true, "DELETE": true, "MERGE": true,
	"CREATE": true, "DROP": true, "ALTER": true, "TRUNCATE": true,
	"COPY": true, "EXPORT": true, "IMPORT": true, "ATTACH": true,
	"DETACH": true, "INSTALL": true, "LOAD": true, "SET": true,
	"RESET": true, "PRAGMA": true, "CALL": true, "USE": true,
	"VACUUM": true, "CHECKPOINT": true, "BEGIN": true, "COMMIT": true,
	"ROLLBACK": true, "ABORT": true, "PREPARE": true, "EXECUTE": true,
	"DEALLOCATE": true, "EXPLAIN": true, "COMMENT": true,
}

// duckdbQueryHead is the first keyword of a query, upper-cased, after
// whitespace, comments and opening parentheses; "" when there is none. It
// skips comments the way DuckDB lexes them: a -- comment ends at \n or \r,
// and block comments nest.
func duckdbQueryHead(q string) string {
	for {
		q = strings.TrimLeft(q, " \t\r\n\f\v(")
		rest, isComment := skipComment(q)
		if !isComment {
			return leadingWord(q)
		}
		if rest == "" {
			return ""
		}
		q = rest
	}
}

// skipComment returns what follows the comment q starts with, and whether it
// starts with one; "" for a comment that never ends.
func skipComment(q string) (string, bool) {
	switch {
	case strings.HasPrefix(q, "--"):
		end := strings.IndexAny(q, "\r\n")
		if end < 0 {
			return "", true
		}
		return q[end+1:], true
	case strings.HasPrefix(q, "/*"):
		end := blockCommentEnd(q)
		if end < 0 {
			return "", true
		}
		return q[end:], true
	}
	return q, false
}

// leadingWord is q's leading run of ASCII letters, digits and underscores,
// upper-cased.
func leadingWord(q string) string {
	end := strings.IndexFunc(q, func(r rune) bool {
		return r != '_' && (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9')
	})
	if end < 0 {
		end = len(q)
	}
	return strings.ToUpper(q[:end])
}

// blockCommentEnd is the index just past the block comment q starts with,
// counting nested /* */ pairs; -1 when it never closes.
func blockCommentEnd(q string) int {
	depth := 0
	for i := 0; i+1 < len(q); i++ {
		switch q[i : i+2] {
		case "/*":
			depth++
			i++
		case "*/":
			depth--
			i++
			if depth == 0 {
				return i + 1
			}
		}
	}
	return -1
}

// DuckDBExtensions is the allowlist, sorted, for anyone outside this package
// who needs to know what a `duckdb` pipeline may name.
//
// It exists so the Console can render one tile per *system the customer has*
// (MySQL, a PDF, a Drive file) without keeping a copy of this list: the box
// serves it in the bootstrap document, the Console renders the intersection of
// what it has a form for and what this deployment accepts. That keeps the
// three-way parity rule (worker baked set ↔ this allowlist ↔ the drafter
// prompt) at three legs instead of four, and makes a box ahead of its Console
// a non-event rather than a save-time refusal.
func DuckDBExtensions() []string {
	return duckdbSupportedExtensions()
}

// duckdbSupportedExtensions lists the allowlist in a stable order — it is also
// what the save-time refusal names, and an error message that reshuffles itself
// between two runs of the same request reads like two different errors.
func duckdbSupportedExtensions() []string {
	names := make([]string, 0, len(duckdbExtensionAllowlist))
	for name := range duckdbExtensionAllowlist {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// duckdbCreds fills what the config deliberately leaves out: attach_params
// substitute the attach template's {placeholder}s on the worker, and secret
// renders as a DuckDB CREATE SECRET for extensions that authenticate that
// way instead of through an ATTACH string. Both are maps of plain strings —
// they travel whole into the pipeline's .age file, never into the config.
type duckdbCreds struct {
	AttachParams map[string]string `json:"attach_params,omitempty"`
	Secret       map[string]string `json:"secret,omitempty"`
	// OAuth is the gdrive extension's credential, in the same shape and under
	// the same member name google_sheets uses — so one workspace Connection
	// serves both, and the customer connects Google once rather than pasting
	// a refresh token into a JSON editor. It never reaches the worker: the
	// serve and render paths flatten it into Secret (see
	// renderDuckDBGoogleSecret), because the extension authenticates through
	// a DuckDB secret, not through a member the worker would have to know.
	OAuth *googleOAuthCredential `json:"oauth,omitempty"`
}

// duckdbGDriveExtension is the one extension in the allowlist that
// authenticates with a Google delegated-user credential.
const duckdbGDriveExtension = "gdrive"

// duckdbGDriveSecretKeys are the DuckDB secret keys the gdrive extension reads.
// Cross-repo contract with the worker's duckdb_source.py; changing a name here
// silently breaks every Drive pipeline.
const (
	// duckdbSecretTypeKey is the worker's own key for a CREATE SECRET's TYPE
	// (duckdb_source.py, _secret_sql) — lowercase, unlike the DuckDB keys.
	duckdbSecretTypeKey         = "type"
	duckdbGDriveProviderKey     = "PROVIDER"
	duckdbGDriveProviderConfig  = "config"
	duckdbGDriveRefreshTokenKey = "REFRESH_TOKEN"
	duckdbGDriveClientIDKey     = "CLIENT_ID"
	duckdbGDriveClientSecretKey = "CLIENT_SECRET"
)

// renderDuckDBGoogleSecret flattens a resolved Google OAuth credential into the
// DuckDB secret the gdrive extension reads, dropping the oauth member so the
// worker sees exactly the hand-written shape it already supports. Sibling
// fields survive: a Drive pipeline may carry its own extra secret keys, and
// wiping them here would be a silent credential loss.
func renderDuckDBGoogleSecret(raw json.RawMessage, o *googleOAuthCredential) (json.RawMessage, error) {
	var creds duckdbCreds
	if !isEmptyJSON(raw) {
		if err := json.Unmarshal(raw, &creds); err != nil {
			return nil, fmt.Errorf("parse duckdb credentials: %w", err)
		}
	}
	creds.OAuth = nil
	if creds.Secret == nil {
		creds.Secret = map[string]string{}
	}
	// Name the secret's type rather than letting the worker default it to the
	// primary extension: with a list, the primary need not be gdrive
	// (["pdf", "gdrive"] is a legal hand-written config), and a
	// CREATE SECRET (TYPE pdf, …) would authenticate nothing.
	if creds.Secret[duckdbSecretTypeKey] == "" {
		creds.Secret[duckdbSecretTypeKey] = duckdbGDriveExtension
	}
	if creds.Secret[duckdbGDriveProviderKey] == "" {
		creds.Secret[duckdbGDriveProviderKey] = duckdbGDriveProviderConfig
	}
	creds.Secret[duckdbGDriveRefreshTokenKey] = o.RefreshToken
	creds.Secret[duckdbGDriveClientIDKey] = o.ClientID
	creds.Secret[duckdbGDriveClientSecretKey] = o.ClientSecret
	return json.Marshal(creds)
}

func validateDuckDBCreds(config, raw json.RawMessage) error {
	var cfg duckdbConfig
	if !isEmptyJSON(config) {
		if err := json.Unmarshal(config, &cfg); err != nil {
			return &ErrInvalidSourceCredentials{Field: "source_config", Msg: fmt.Sprintf("duckdb: invalid sourceConfig JSON: %v", err)}
		}
	}

	var creds duckdbCreds
	if !isEmptyJSON(raw) {
		if err := json.Unmarshal(raw, &creds); err != nil {
			return &ErrInvalidSourceCredentials{Field: "source_credentials", Msg: fmt.Sprintf("duckdb: invalid sourceCredentials JSON: %v", err)}
		}
	}

	if err := validateDuckDBAttachParams(cfg.Attach, creds.AttachParams); err != nil {
		return err
	}
	return validateDuckDBOAuth(cfg, creds.OAuth)
}

// validateDuckDBAttachParams checks that every placeholder in the attach
// template is fillable, or the first run fails on the box instead of the save
// failing here. A credential-less source (a public MySQL endpoint) is a
// template with no placeholders and no credentials — valid.
func validateDuckDBAttachParams(attach string, params map[string]string) error {
	var missing []string
	seen := map[string]bool{}
	for _, m := range duckdbPlaceholderRe.FindAllStringSubmatch(attach, -1) {
		if _, ok := params[m[1]]; !ok && !seen[m[1]] {
			seen[m[1]] = true
			missing = append(missing, m[1])
		}
	}
	if len(missing) > 0 {
		return &ErrInvalidSourceCredentials{Field: "attach_params", Msg: fmt.Sprintf("duckdb: attach_params missing %s required by the attach template", strings.Join(missing, ", "))}
	}
	return nil
}

// validateDuckDBOAuth refuses a Google OAuth credential on a config that does
// not load gdrive. That refusal is load-bearing: it is what lets the serve and
// render paths read "a duckdb credential with an oauth member" as "gdrive"
// without carrying source_config around to check. It asks whether gdrive is
// *among* the loaded extensions, not whether it is the only one — a PDF in
// Drive loads ["gdrive", "pdf"] and is still a Google-backed source.
func validateDuckDBOAuth(cfg duckdbConfig, o *googleOAuthCredential) error {
	if o == nil {
		return nil
	}
	if !cfg.hasExtension(duckdbGDriveExtension) {
		return &ErrInvalidSourceCredentials{Field: "oauth", Msg: fmt.Sprintf("duckdb: oauth credentials are only used by the %q extension; this pipeline does not load it, so use secret instead", duckdbGDriveExtension)}
	}
	return validateGoogleOAuth("duckdb", o)
}
