package workspace_test

import (
	"encoding/json"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

// The store reads a pipeline's connection from pipelines.connection_id and
// gives the credentials that reference, whatever their own copy says.
func TestCredentialsWithConnection(t *testing.T) {
	for _, tc := range []struct {
		name, sourceType, creds, conn, want string
	}{
		{"in step, byte for byte", "google_sheets", `{"oauth": {"connection_id":"c1"}}`, "c1", `{"oauth": {"connection_id":"c1"}}`},
		{"copy missing", "google_sheets", `{}`, "c1", `{"oauth":{"connection_id":"c1"}}`},
		{"nothing stored", "google_sheets", ``, "c1", `{"oauth":{"connection_id":"c1"}}`},
		{"copy missing beside duckdb secrets", "duckdb", `{"secrets":{"k":"v"}}`, "c1", `{"oauth":{"connection_id":"c1"},"secrets":{"k":"v"}}`},
		{"copy names another", "duckdb", `{"oauth":{"connection_id":"c2"},"secrets":{"k":"v"}}`, "c1", `{"oauth":{"connection_id":"c1"},"secrets":{"k":"v"}}`},
		{"stale copy, no column", "google_sheets", `{"oauth":{"connection_id":"gone"}}`, "", `{}`},
		{"stale copy beside duckdb secrets", "duckdb", `{"oauth":{"connection_id":"gone"},"secrets":{"k":"v"}}`, "", `{"secrets":{"k":"v"}}`},
		{"embedded token, no column", "google_sheets", `{"oauth":{"refresh_token":"1//t"}}`, "", `{"oauth":{"refresh_token":"1//t"}}`},
		{"service account, no column", "google_sheets", `{"service_account_key":{"client_email":"a"}}`, "", `{"service_account_key":{"client_email":"a"}}`},
		// Unreachable today (the column is only ever set from a bare
		// reference), pinned all the same: the column replaces whatever
		// oauth member there is, and nothing else.
		{"column over an embedded token", "google_sheets", `{"oauth":{"refresh_token":"1//t"}}`, "c1", `{"oauth":{"connection_id":"c1"}}`},
		{"column beside a service account", "google_sheets", `{"service_account_key":{"client_email":"a"}}`, "c1", `{"oauth":{"connection_id":"c1"},"service_account_key":{"client_email":"a"}}`},
		{"not a Google source", "rest_api", `{"oauth":{"connection_id":"c1"}}`, "", `{"oauth":{"connection_id":"c1"}}`},
		{"not an object", "google_sheets", `[1]`, "c1", `[1]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := workspace.CredentialsWithConnection(tc.sourceType, json.RawMessage(tc.creds), tc.conn)
			if string(got) != tc.want {
				t.Errorf("got %s, want %s", got, tc.want)
			}
			if tc.sourceType == "rest_api" || tc.creds == `[1]` {
				return
			}
			if ref := workspace.CredentialConnectionRef(tc.sourceType, got); tc.conn != "" && ref != tc.conn {
				t.Errorf("reference %q, want %q", ref, tc.conn)
			}
		})
	}
}

// The store writes no copy of the connection into the credentials: the
// column holds it.
func TestStoredCredentials(t *testing.T) {
	for _, tc := range []struct{ name, sourceType, creds, want string }{
		{"a bare reference", "google_sheets", `{"oauth":{"connection_id":"c1"}}`, `{}`},
		{"beside duckdb secrets", "duckdb", `{"oauth":{"connection_id":"c1"},"secrets":{"k":"v"}}`, `{"secrets":{"k":"v"}}`},
		// The whole member goes: a reference carries nothing else a
		// reader uses (attachConnection stores {connection_id} alone).
		{"a reference with leftovers", "google_sheets", `{"oauth":{"connection_id":"c1","email":"a@example.com"}}`, `{}`},
		{"an embedded token", "google_sheets", `{"oauth":{"refresh_token":"1//t"}}`, `{"oauth":{"refresh_token":"1//t"}}`},
		{"none", "google_sheets", `{"service_account_key":{"client_email":"a"}}`, `{"service_account_key":{"client_email":"a"}}`},
		{"not a Google source", "rest_api", `{"oauth":{"connection_id":"c1"}}`, `{"oauth":{"connection_id":"c1"}}`},
		{"nothing", "google_sheets", ``, ``},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := workspace.StoredCredentials(tc.sourceType, json.RawMessage(tc.creds)); string(got) != tc.want {
				t.Errorf("got %s, want %s", got, tc.want)
			}
		})
	}
}
