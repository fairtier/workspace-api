package core

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

func TestResourceTokenAuth(t *testing.T) {
	jwks, sign := testJWKS(t)
	const (
		issuer   = "https://auth.example.test"
		resource = "https://api.example.test/mcp"
	)
	const claudeAI = "https://claude.ai/oauth/mcp-oauth-client-metadata"
	auth := ResourceTokenAuth{JWKS: jwks, Issuer: issuer, Resource: resource, Organization: "acme", AllowedClients: []string{claudeAI}}
	exp := time.Now().Add(time.Hour).Truncate(time.Second)

	// What Casdoor 4.29 mints for an authorization-code grant with
	// resource=<the MCP URL> (claims as observed in a local trial).
	good := func() jwt.MapClaims {
		return jwt.MapClaims{
			"iss": issuer, "aud": []string{resource}, "sub": "0509422b-7d27-4441-b813-9ea4ac166523",
			"exp": exp.Unix(), "owner": "acme", "name": "alice", "displayName": "Alice",
			"email": "alice@example.test", "tokenType": "access-token",
			"scope": "workspace:read workspace:write offline_access",
			"azp":   "https://claude.ai/oauth/mcp-oauth-client-metadata",
		}
	}

	id, err := auth.Authenticate(context.Background(), sign(good()))
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	if id.UserID != "0509422b-7d27-4441-b813-9ea4ac166523" || !id.ExpiresAt.Equal(exp) ||
		id.ClientID != "https://claude.ai/oauth/mcp-oauth-client-metadata" || id.Profile.Email != "alice@example.test" {
		t.Errorf("identity = %+v", id)
	}
	if !slices.Equal(id.Scopes, []string{"workspace:read", "workspace:write", "offline_access"}) {
		t.Errorf("scopes = %v", id.Scopes)
	}

	// A single-string aud is as good as a one-element array.
	c := good()
	c["aud"] = resource
	if _, err := auth.Authenticate(context.Background(), sign(c)); err != nil {
		t.Errorf("string aud: %v", err)
	}
	// No scope claim is no scopes, not an invalid token (/mcp then answers
	// insufficient_scope).
	c = good()
	delete(c, "scope")
	if id, err := auth.Authenticate(context.Background(), sign(c)); err != nil || len(id.Scopes) != 0 {
		t.Errorf("no scope: %v %v", id.Scopes, err)
	}

	with := func(k string, v any) string {
		c := good()
		if v == nil {
			delete(c, k)
		} else {
			c[k] = v
		}
		return sign(c)
	}
	for name, token := range map[string]string{
		"garbage": "not-a-jwt",
		// A Console sign-in token: aud is the Console's client ID.
		"console token":       with("aud", []string{"console-client-id"}),
		"no aud":              with("aud", nil),
		"other resource":      with("aud", []string{"https://api.other.test/mcp"}),
		"resource with slash": with("aud", []string{resource + "/"}),
		"wrong issuer":        with("iss", "https://evil.example.test"),
		"expired":             with("exp", time.Now().Add(-time.Minute).Unix()),
		"no exp":              with("exp", nil),
		"refresh token":       with("tokenType", "refresh-token"),
		"id token":            with("tokenType", "id-token"),
		"no token type":       with("tokenType", nil),
		"other organization":  with("owner", "built-in"),
		"no organization":     with("owner", nil),
		"service account":     with("sub", "admin/dlt-worker"),
		"no subject":          with("sub", nil),
		"DPoP-bound":          with("cnf", map[string]any{"jkt": "abc"}),
		// A client someone registered on the Casdoor (or any other of its
		// applications): it chose where the code went.
		"client not allowed": with("azp", "f2c1d9a0b7e4c3a8d6e5"),
		"no client":          with("azp", nil),
		"client prefix":      with("azp", claudeAI+"/x"),
		// Scope lists Casdoor and this server could read differently: Casdoor
		// splits on spaces only, so it saw no workspace scope (and asked for no
		// consent) in each of these.
		"comma scopes":        with("scope", "workspace:read,workspace:write"),
		"comma and space":     with("scope", "workspace:read, workspace:write"),
		"plus scopes":         with("scope", "workspace:read+workspace:write"),
		"tab scopes":          with("scope", "workspace:read\tworkspace:write"),
		"newline scopes":      with("scope", "workspace:read\nworkspace:write"),
		"double space":        with("scope", "workspace:read  workspace:write"),
		"leading space":       with("scope", " workspace:write"),
		"trailing space":      with("scope", "workspace:write "),
		"non-ASCII separator": with("scope", "workspace:read\u00a0workspace:write"),
		"quote in scope":      with("scope", `workspace:"write"`),
		"unsigned alg none":   unsigned(good()),
		"signed by another key": func() string {
			_, otherSign := testJWKS(t)
			return otherSign(good())
		}(),
	} {
		if _, err := auth.Authenticate(context.Background(), token); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}

	// Misconfiguration fails closed rather than skipping a check.
	for name, a := range map[string]ResourceTokenAuth{
		"no resource":     {JWKS: jwks, Issuer: issuer, Organization: "acme", AllowedClients: []string{claudeAI}},
		"no organization": {JWKS: jwks, Issuer: issuer, Resource: resource, AllowedClients: []string{claudeAI}},
		"no issuer":       {JWKS: jwks, Resource: resource, Organization: "acme", AllowedClients: []string{claudeAI}},
		"no clients":      {JWKS: jwks, Issuer: issuer, Resource: resource, Organization: "acme"},
	} {
		if _, err := a.Authenticate(context.Background(), sign(good())); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func unsigned(claims jwt.MapClaims) string {
	s, err := jwt.NewWithClaims(jwt.SigningMethodNone, claims).SignedString(jwt.UnsafeAllowNoneSignatureType)
	if err != nil {
		panic(err)
	}
	return s
}
