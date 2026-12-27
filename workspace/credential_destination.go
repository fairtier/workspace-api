package workspace

import (
	"encoding/json"
	"fmt"
)

// Source credentials are write-only: no API hands them back, and an edit form
// that leaves them blank keeps the stored ones ("leave empty to keep"). That
// is only safe while the stored credentials keep going where they went when
// someone typed them in. A save, a test or a repo edit that changes where a
// source sends its credentials, and keeps the stored ones, would let anyone
// who may edit the pipeline aim its password or keys at a server of their
// choosing — the credential is write-only to them, but not to that server.
//
// So the source_config fields that decide a credential's destination must be
// unchanged for the stored credentials to be kept; changing one means entering
// the credentials again. The worker enforces the same rule on what it runs,
// whatever the repo file says: bindCredentials records the destination in the
// credentials it is served. rest_api is not here: its secrets are bound to
// the origins they were entered for (resolveRestAPICredentials), which the
// worker enforces too. sql_database's credentials carry their own destination
// while they are a whole connection string; a config that names its host
// (sqlDatabaseConnection) binds the password to host, port, database,
// username and sslmode. Source types whose credentials only ever go to one
// place (google_sheets, file_upload) name nothing.

// checkStoredCredentialReuse refuses to keep stored's credentials for a source
// of type sourceType configured as config when that could send them somewhere
// else than stored's own config does. unknown marks stored credentials this
// process cannot read (an externally managed file): they are assumed present.
func checkStoredCredentialReuse(stored *Pipeline, unknown bool, sourceType string, config json.RawMessage) error {
	if !unknown && isEmptyJSON(stored.SourceCredentials) {
		return nil
	}
	if sourceType != stored.SourceType {
		return credentialsRequired("source_type")
	}
	fields, was, err := credentialDestination(stored.SourceType, stored.SourceConfig)
	if err != nil {
		return credentialsRequired("source_config")
	}
	_, now, err := credentialDestination(sourceType, config)
	if err != nil || now != was {
		return credentialsRequired(fields)
	}
	return nil
}

func credentialsRequired(fields string) error {
	return &ErrInvalidSourceCredentials{
		Field: "source_credentials",
		Msg: fmt.Sprintf("the stored credentials can only be kept while %s stays the same; "+
			"enter the credentials again to use them with the changed source", fields),
	}
}

// credentialDestination returns, for a source type, the names of the
// source_config fields that decide where its credentials are sent and a
// canonical value of them to compare.
func credentialDestination(sourceType string, config json.RawMessage) (fields, value string, err error) {
	binding, err := destinationBinding(sourceType, config)
	if err != nil || binding == nil {
		return "", "", err
	}
	b, err := json.Marshal(binding)
	return destinationFields[sourceType], string(b), err
}

// destinationFields names, per bound source type, what its binding holds.
var destinationFields = map[string]string{
	"filesystem":     "bucket_url",
	SourceTypeDuckDB: "attach, the extensions and the tables' queries",
	"sql_database":   "host, port, database, username and sslmode",
}

// destinationBinding is the destination a source sends its credentials to,
// in the form the worker checks it in (dlt-worker's credential_binding.py
// computes the same object from the definition it runs). nil for a source
// type whose credentials carry their own destination.
//
// duckdb's is the attach template (the stored attach_params are interpolated
// into it, host included), the extensions loaded and the tables' queries. A
// query counts because it can send a credential on: an http or object-store
// secret applies to whatever URL a query reads, and a query can read what the
// engine knows about its attached database into a URL of its own. So a duckdb
// pipeline whose query changes needs its credentials again.
func destinationBinding(sourceType string, config json.RawMessage) (map[string]any, error) {
	switch sourceType {
	case "filesystem":
		var c filesystemConfig
		if err := unmarshalConfig(config, &c); err != nil {
			return nil, err
		}
		return map[string]any{"source_type": sourceType, "bucket_url": c.BucketURL}, nil
	case SourceTypeDuckDB:
		var c duckdbConfig
		if err := unmarshalConfig(config, &c); err != nil {
			return nil, err
		}
		load, _ := c.loadList()
		if load == nil {
			load = []string{}
		}
		queries := make([]string, 0, len(c.Tables))
		for _, t := range c.Tables {
			queries = append(queries, t.Query)
		}
		return map[string]any{"source_type": sourceType, "attach": c.Attach, "extensions": load, "queries": queries}, nil
	case "sql_database":
		return sqlDatabaseDestination(config), nil
	default:
		return nil, nil
	}
}

// credentialBindingKey is the top-level key of a served filesystem or duckdb
// credential that records its destination. Only this service writes it, and
// only when it serves the credential (the poll and the rendered
// .credentials.age file); it is never stored.
const credentialBindingKey = "destination"

// bindCredentials returns creds as the worker gets them: for a filesystem or
// duckdb source, with the destination of the saved config under
// credentialBindingKey. The worker refuses to use them with a definition
// whose destination differs, which is what stops a push to the box's
// pipelines repo from doing what checkStoredCredentialReuse refuses here.
//
// The saved config is the right one to bind to: every path that changes it
// while keeping the credentials goes through checkStoredCredentialReuse, so
// its destination is the one the credentials were entered for. A config whose
// destination cannot be read is served with no binding, which the worker
// refuses for polled credentials.
func bindCredentials(sourceType string, config, creds json.RawMessage) json.RawMessage {
	if _, bound := destinationFields[sourceType]; !bound || isEmptyJSON(creds) || !recordsBinding(sourceType, config) {
		return creds
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(creds, &m); err != nil || m == nil {
		return creds
	}
	delete(m, credentialBindingKey)
	if binding, ok := servedDestination(sourceType, config); ok {
		m[credentialBindingKey] = binding
	}
	return marshalOr(m, creds)
}

// sqlDatabaseDestination is a sql_database source's binding: its connection
// fields when the config names its host, the source type alone when the
// destination is inside a connection_string credential (as the poll served
// it before the split; a config that cannot be read is refused by its
// validator).
func sqlDatabaseDestination(config json.RawMessage) map[string]any {
	var c sqlDatabaseConfig
	if unmarshalConfig(config, &c) != nil || !c.split() {
		return map[string]any{"source_type": "sql_database"}
	}
	var port int64
	if c.Port != nil {
		port = *c.Port
	}
	return map[string]any{
		"source_type": "sql_database", "host": c.Host, "port": port,
		"database": c.Database, "username": c.Username, "sslmode": c.SSLMode,
	}
}

// recordsBinding reports whether credentials of this source are served with
// their destination inside: every bound type's but a sql_database
// connection_string's, whose destination is the string itself (the poll
// still serves its source type).
func recordsBinding(sourceType string, config json.RawMessage) bool {
	if sourceType != "sql_database" {
		return true
	}
	var c sqlDatabaseConfig
	return unmarshalConfig(config, &c) == nil && c.split()
}

// pollDestination is what the poll serves as a pipeline's
// credential_destination: servedDestination for a bound source type, and the
// saved source type alone for any other, so the worker also refuses a
// definition that turns, say, a sql_database pipeline into a filesystem one
// next to an older credential file of that type.
func pollDestination(sourceType string, config json.RawMessage) json.RawMessage {
	if _, bound := destinationFields[sourceType]; !bound {
		b, _ := json.Marshal(map[string]string{"source_type": sourceType})
		return b
	}
	b, _ := servedDestination(sourceType, config)
	return b
}

// servedDestination is destinationBinding as JSON, or false for a config
// whose destination cannot be read: a duckdb config with no valid extension
// list included, which the comparison above tolerates but the worker would
// refuse to run anyway.
func servedDestination(sourceType string, config json.RawMessage) (json.RawMessage, bool) {
	if _, bound := destinationFields[sourceType]; !bound {
		return nil, false
	}
	if sourceType == SourceTypeDuckDB {
		var c duckdbConfig
		if unmarshalConfig(config, &c) != nil {
			return nil, false
		}
		if _, err := c.loadList(); err != nil {
			return nil, false
		}
	}
	binding, err := destinationBinding(sourceType, config)
	if err != nil || binding == nil {
		return nil, false
	}
	b, err := json.Marshal(binding)
	return b, err == nil
}

func marshalOr(m map[string]json.RawMessage, fallback json.RawMessage) json.RawMessage {
	out, err := json.Marshal(m)
	if err != nil {
		return fallback
	}
	return out
}

// refuseEnteredBinding refuses credentials that carry credentialBindingKey:
// the binding is recorded by this service from the config, never taken from
// a request.
func refuseEnteredBinding(sourceType string, raw json.RawMessage) error {
	if _, bound := destinationFields[sourceType]; !bound || isEmptyJSON(raw) {
		return nil
	}
	var m map[string]json.RawMessage
	if json.Unmarshal(raw, &m) != nil {
		return nil // the type's own validator names the problem
	}
	if _, ok := m[credentialBindingKey]; ok {
		return &ErrInvalidSourceCredentials{
			Field: credentialBindingKey,
			Msg:   fmt.Sprintf("%s: %s is recorded by the server from the source config; send only the credentials", sourceType, credentialBindingKey),
		}
	}
	return nil
}

func unmarshalConfig(config json.RawMessage, v any) error {
	if isEmptyJSON(config) {
		return nil
	}
	return json.Unmarshal(config, v)
}
