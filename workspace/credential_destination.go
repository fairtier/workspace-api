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
// the credentials again. rest_api is not here: its secrets are bound to the
// origins they were entered for (resolveRestAPICredentials), which the worker
// enforces too. Source types whose credentials carry their own destination
// (sql_database: the host is in the connection string) or only ever go to one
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
	switch sourceType {
	case "filesystem":
		var c filesystemConfig
		if err := unmarshalConfig(config, &c); err != nil {
			return "", "", err
		}
		return "bucket_url", c.BucketURL, nil
	case SourceTypeDuckDB:
		return duckdbDestination(config)
	default:
		return "", "", nil
	}
}

// duckdbDestination is the attach template (the stored attach_params are
// interpolated into it, host included), the extensions loaded and the tables'
// queries. A query counts because it can send a credential on: an http or
// object-store secret applies to whatever URL a query reads, and a query can
// read what the engine knows about its attached database into a URL of its
// own. So a duckdb pipeline whose query changes needs its credentials again.
func duckdbDestination(config json.RawMessage) (string, string, error) {
	var c duckdbConfig
	if err := unmarshalConfig(config, &c); err != nil {
		return "", "", err
	}
	load, _ := c.loadList()
	d := struct {
		Attach     string   `json:"attach"`
		Extensions []string `json:"extensions"`
		Queries    []string `json:"queries,omitempty"`
	}{Attach: c.Attach, Extensions: load}
	for _, t := range c.Tables {
		d.Queries = append(d.Queries, t.Query)
	}
	b, err := json.Marshal(d)
	return "attach, the extensions and the tables' queries", string(b), err
}

func unmarshalConfig(config json.RawMessage, v any) error {
	if isEmptyJSON(config) {
		return nil
	}
	return json.Unmarshal(config, v)
}
