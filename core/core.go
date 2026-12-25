// Package core is the shared kernel between the control plane (domain) and
// the workspace plane (workspace): the types both planes need, plus the
// caller-identity and auth-interceptor primitives both planes authenticate
// with ([auth.go]). It must stay tiny — no ports, no services, and no I/O
// beyond token verification's own JWKS fetches — and it may import neither
// plane (enforced by depguard).
package core

import "strings"

// UserID is a strongly-typed identifier for users (Casdoor subject claim).
type UserID string

func (id UserID) String() string { return string(id) }

// serviceAccountPrefix is the Casdoor owner every application lives under.
// Applications are always created under the built-in "admin" owner (that is
// also why a Lakekeeper principal reads "oidc~admin/<app>"), and a
// client-credentials token's subject is that application id — so the prefix
// identifies a machine caller, and only the platform can mint one.
const serviceAccountPrefix = "admin/"

// ServiceAccountApp returns the Casdoor application name behind a
// client-credentials subject ("admin/<app>"), and false for a person.
func (id UserID) ServiceAccountApp() (string, bool) {
	app, ok := strings.CutPrefix(string(id), serviceAccountPrefix)
	if !ok || app == "" {
		return "", false
	}
	return app, true
}

// tokenPrincipalPrefix starts the subject a workspace-owned access token acts
// as ("ftw-token:<token id>"). No Casdoor user ID has this shape (a bare
// UUID, or "<org>/<name>"), and every sign-in verifier here refuses a subject
// that does, so the principal can only ever come from a token row.
const tokenPrincipalPrefix = "ftw-token:"

// TokenPrincipal is the subject a workspace-owned access token with this id
// acts as.
func TokenPrincipal(tokenID string) UserID { return UserID(tokenPrincipalPrefix + tokenID) }

// IsTokenPrincipal reports whether the subject is a workspace-owned access
// token's principal rather than a person.
func (id UserID) IsTokenPrincipal() bool {
	return strings.HasPrefix(string(id), tokenPrincipalPrefix)
}

// IsServiceAccount reports whether the subject identifies a Casdoor
// application rather than a person.
//
// End-user surfaces must reject those, because a Casdoor issuer signs more
// than its Console users: every Lakekeeper data-platform service account is a
// Casdoor application, and those client credentials are handed to end users
// for BYO-dbt/BYO-Rill with role "reader". Without this check a read-only
// warehouse credential is also a valid workspace-user token.
func (id UserID) IsServiceAccount() bool {
	_, ok := id.ServiceAccountApp()
	return ok
}
