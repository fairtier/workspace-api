package main

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/duckflight"
	"github.com/fairtier/workspace-api/mcpserver"
	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

func TestLoadMCPConfig(t *testing.T) {
	ws := &workspace.Workspace{CustomerDomain: "customer-acme.example.com"}
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

	cfg := loadMCPConfig(env(nil), ws)
	if cfg.Enabled {
		t.Error("MCP is on by default")
	}
	if cfg.APIURL != "https://api.customer-acme.example.com" {
		t.Errorf("default API URL = %q", cfg.APIURL)
	}
	wsIssuer := &workspace.Workspace{CustomerDomain: "customer-acme.example.com", CasdoorIssuer: "https://auth.example.com/"}
	if got := loadMCPConfig(env(nil), wsIssuer).CasdoorDialURL; got != "https://auth.example.com" {
		t.Errorf("default Casdoor dial URL = %q, want the issuer", got)
	}
	if got := loadMCPConfig(env(map[string]string{"WORKSPACE_CASDOOR_DIAL_URL": " http://casdoor:8000/ "}), wsIssuer).CasdoorDialURL; got != "http://casdoor:8000" {
		t.Errorf("Casdoor dial URL = %q", got)
	}
	cfg = loadMCPConfig(env(map[string]string{"MCP_ENABLED": "true", "WORKSPACE_API_URL": "https://data.example.com/"}), ws)
	if !cfg.Enabled || cfg.APIURL != "https://data.example.com" {
		t.Errorf("cfg = %+v", cfg)
	}
	if loadMCPConfig(env(map[string]string{"MCP_ENABLED": "1"}), ws).Enabled {
		t.Error(`MCP_ENABLED=1 enabled it; only "true" does`)
	}
	// Strict is the default: the lexical guard alone is not a boundary, so
	// falling back to it takes an explicit "false".
	if !cfg.RequireReadOnlyEngine {
		t.Error("MCP_REQUIRE_READONLY_ENGINE is off by default")
	}
	for _, v := range []string{"true", "", "0", "no", "False"} {
		if !loadMCPConfig(env(map[string]string{"MCP_REQUIRE_READONLY_ENGINE": v}), ws).RequireReadOnlyEngine {
			t.Errorf("MCP_REQUIRE_READONLY_ENGINE=%q turned strict mode off; only \"false\" does", v)
		}
	}
	if loadMCPConfig(env(map[string]string{"MCP_REQUIRE_READONLY_ENGINE": "false"}), ws).RequireReadOnlyEngine {
		t.Error("MCP_REQUIRE_READONLY_ENGINE=false did not turn strict mode off")
	}
}

func TestBuildMCPQueryIsReadOnly(t *testing.T) {
	q := buildMCPQuery(mcpConfig{RequireReadOnlyEngine: true}, slog.New(slog.DiscardHandler), &workspace.StaticResolver{}, duckflight.NewClient())
	if q.ReadOnly == nil || !q.ReadOnly.Strict {
		t.Fatalf("MCP query server = %+v, want read-only sessions in strict mode", q)
	}
}

// MCP_QUERY_TIMEOUT: 30s unless set, never longer than the Console's own
// bound, and a value that is not a positive duration is said and replaced.
func TestLoadQueryTimeout(t *testing.T) {
	for v, want := range map[string]time.Duration{
		"":      30 * time.Second,
		" 10s ": 10 * time.Second,
		"2m":    server.MaxStatementTimeout,
		"0":     30 * time.Second,
		"-5s":   30 * time.Second,
		"30":    30 * time.Second,
		"soon":  30 * time.Second,
	} {
		got, problem := loadQueryTimeout(v)
		if got != want {
			t.Errorf("MCP_QUERY_TIMEOUT=%q: %v, want %v", v, got, want)
		}
		if wantProblem := !slices.Contains([]string{"", " 10s "}, v); (problem != "") != wantProblem {
			t.Errorf("MCP_QUERY_TIMEOUT=%q: problem %q, want one: %v", v, problem, wantProblem)
		}
	}
	ws := &workspace.Workspace{CustomerDomain: "customer-acme.example.com"}
	cfg := loadMCPConfig(func(k string) string { return map[string]string{"MCP_QUERY_TIMEOUT": "12s"}[k] }, ws)
	q := buildMCPQuery(cfg, slog.New(slog.DiscardHandler), &workspace.StaticResolver{}, duckflight.NewClient())
	if q.Timeout() != 12*time.Second {
		t.Errorf("MCP query server timeout = %v, want 12s", q.Timeout())
	}
	if got := sqlSafety(q)(t.Context()).StatementTimeoutSeconds; got != 12 {
		t.Errorf("agent_sql.statement_timeout_seconds = %v, want 12", got)
	}
	// A config built by hand (no env read) still gets the default.
	if q := buildMCPQuery(mcpConfig{}, slog.New(slog.DiscardHandler), &workspace.StaticResolver{}, duckflight.NewClient()); q.Timeout() != 30*time.Second {
		t.Errorf("default MCP query server timeout = %v, want 30s", q.Timeout())
	}
}

func TestToSQLSafety(t *testing.T) {
	for mode, want := range map[server.AgentSQLMode]string{
		server.AgentSQLEngineCredential: "engine",
		server.AgentSQLEngineHeader:     "engine",
		server.AgentSQLGuardOnly:        "guard_only",
		server.AgentSQLRefused:          "refused",
		server.AgentSQLUnknown:          "unknown",
	} {
		if got := toSQLSafety(mode, "").EnforcedBy; got != want {
			t.Errorf("%s: enforced_by = %q, want %q", mode, got, want)
		}
	}
}

func TestBuildMCP(t *testing.T) {
	ws := &workspace.Workspace{Slug: "acme", CasdoorIssuer: "https://auth.example.com"}
	resolver := &workspace.StaticResolver{Workspace: *ws}
	logger := slog.New(slog.DiscardHandler)
	serve := func(mount func(*http.ServeMux), path string) int {
		mux := http.NewServeMux()
		mount(mux)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader("{}")))
		return rec.Code
	}

	tokens, mount := buildMCP(mcpConfig{}, logger, ws, resolver, &workspace.MemoryAccessTokenStore{}, &workspace.StaticMemberDirectory{}, core.UserAuth{}, mcpserver.Backends{}, nil)
	if tokens != nil {
		t.Error("AccessTokenService built while MCP is disabled")
	}
	if code := serve(mount, "/mcp"); code != http.StatusNotFound {
		t.Errorf("disabled: /mcp answered %d, want 404", code)
	}

	tokens, mount = buildMCP(mcpConfig{Enabled: true, APIURL: "https://api.example.com"}, logger, ws, resolver, &workspace.MemoryAccessTokenStore{}, &workspace.StaticMemberDirectory{}, core.UserAuth{}, mcpserver.Backends{}, nil)
	if tokens == nil {
		t.Fatal("no AccessTokenService while MCP is enabled")
	}
	if code := serve(mount, "/mcp"); code != http.StatusUnauthorized {
		t.Errorf("enabled: unauthenticated /mcp answered %d, want 401", code)
	}
}

func TestLoadMCPConfigOAuth(t *testing.T) {
	ws := &workspace.Workspace{CustomerDomain: "customer-acme.example.com", CasdoorIssuer: "https://auth.customer-acme.example.com/"}
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

	cfg := loadMCPConfig(env(nil), ws)
	if cfg.oauthEnabled() {
		t.Error("OAuth is on by default")
	}
	if cfg.IntrospectionURL != "https://auth.customer-acme.example.com/api/login/oauth/introspect" {
		t.Errorf("default introspection URL = %q", cfg.IntrospectionURL)
	}
	if loadMCPConfig(env(map[string]string{"MCP_OAUTH_INTROSPECTION_CLIENT_ID": "id"}), ws).oauthEnabled() {
		t.Error("a client ID without a secret turned OAuth on")
	}
	pair := map[string]string{
		"MCP_OAUTH_INTROSPECTION_CLIENT_ID":     "id\n",
		"MCP_OAUTH_INTROSPECTION_CLIENT_SECRET": " secret\n",
		"MCP_OAUTH_INTROSPECTION_URL":           "http://casdoor:8000/api/login/oauth/introspect",
	}
	// An introspection client without the clients to accept stays off:
	// the audience alone does not say who holds a token.
	if c := loadMCPConfig(env(pair), ws); c.oauthEnabled() || !strings.Contains(c.oauthIncomplete(), "MCP_OAUTH_ALLOWED_CLIENTS") {
		t.Errorf("without MCP_OAUTH_ALLOWED_CLIENTS: enabled %v, incomplete %q", c.oauthEnabled(), c.oauthIncomplete())
	}
	if c := loadMCPConfig(env(map[string]string{"MCP_OAUTH_INTROSPECTION_CLIENT_ID": "id", "MCP_OAUTH_ALLOWED_CLIENTS": "c"}), ws); !strings.Contains(c.oauthIncomplete(), "MCP_OAUTH_INTROSPECTION_CLIENT_SECRET") {
		t.Errorf("without a secret: incomplete %q", c.oauthIncomplete())
	}
	if c := loadMCPConfig(env(nil), ws); c.oauthIncomplete() != "" {
		t.Errorf("unconfigured: incomplete %q", c.oauthIncomplete())
	}
	pair["MCP_OAUTH_ALLOWED_CLIENTS"] = " https://claude.ai/oauth/mcp-oauth-client-metadata,\nclient-b  client-c "
	cfg = loadMCPConfig(env(pair), ws)
	if !cfg.oauthEnabled() || cfg.IntrospectionClientID != "id" || cfg.IntrospectionClientSecret != "secret" ||
		cfg.IntrospectionURL != "http://casdoor:8000/api/login/oauth/introspect" ||
		!slices.Equal(cfg.AllowedClients, []string{"https://claude.ai/oauth/mcp-oauth-client-metadata", "client-b", "client-c"}) {
		t.Errorf("cfg = %+v", cfg)
	}
	if cfg.oauthIncomplete() != "" {
		t.Errorf("complete: incomplete %q", cfg.oauthIncomplete())
	}
}

// The protected-resource metadata names the authorization server only when
// /mcp accepts its tokens.
func TestBuildMCPAdvertisesAuthorizationServerOnlyWithOAuth(t *testing.T) {
	ws := &workspace.Workspace{Slug: "acme", CasdoorOrg: "acme", CasdoorIssuer: "https://auth.example.com"}
	resolver := &workspace.StaticResolver{Workspace: *ws}
	logger := slog.New(slog.DiscardHandler)
	meta := func(cfg mcpConfig) map[string]any {
		_, mount := buildMCP(cfg, logger, ws, resolver, &workspace.MemoryAccessTokenStore{}, &workspace.StaticMemberDirectory{}, core.UserAuth{}, mcpserver.Backends{}, nil)
		mux := http.NewServeMux()
		mount(mux)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/.well-known/oauth-protected-resource/mcp", nil))
		var m map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
			t.Fatalf("metadata: %v (%s)", err, rec.Body)
		}
		return m
	}

	off := meta(mcpConfig{Enabled: true, APIURL: "https://api.example.com"})
	if as, _ := off["authorization_servers"].([]any); len(as) != 0 {
		t.Errorf("OAuth off: authorization_servers = %v", as)
	}
	on := meta(mcpConfig{Enabled: true, APIURL: "https://api.example.com", IntrospectionClientID: "id", IntrospectionClientSecret: "s", AllowedClients: []string{"client"}})
	if as, _ := on["authorization_servers"].([]any); len(as) != 1 || as[0] != "https://auth.example.com" {
		t.Errorf("OAuth on: authorization_servers = %v", on["authorization_servers"])
	}
	if on["resource"] != "https://api.example.com/mcp" {
		t.Errorf("resource = %v", on["resource"])
	}
}

func TestBuildMCPRefusesOAuthWithoutWorkspaceIdentity(t *testing.T) {
	ws := &workspace.Workspace{Slug: "acme", CasdoorIssuer: "https://auth.example.com"} // no CasdoorOrg
	_, mount := buildMCP(mcpConfig{Enabled: true, APIURL: "https://api.example.com", IntrospectionClientID: "id", IntrospectionClientSecret: "s", AllowedClients: []string{"client"}},
		slog.New(slog.DiscardHandler), ws, &workspace.StaticResolver{Workspace: *ws}, &workspace.MemoryAccessTokenStore{}, &workspace.StaticMemberDirectory{}, core.UserAuth{}, mcpserver.Backends{}, nil)
	mux := http.NewServeMux()
	mount(mux)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/.well-known/oauth-protected-resource/mcp", nil))
	if strings.Contains(rec.Body.String(), "authorization_servers") {
		t.Errorf("OAuth advertised without an organization: %s", rec.Body)
	}
}

// With OAuth on, the issuer's RFC 8414 document is served for the
// deployment to route to: client ID metadata documents on, no registration,
// public clients with PKCE, the workspace scopes. Off, it is not served.
func TestBuildMCPServesAuthorizationServerMetadataOnlyWithOAuth(t *testing.T) {
	ws := &workspace.Workspace{Slug: "acme", CasdoorOrg: "acme", CasdoorIssuer: "https://auth.example.com"}
	get := func(cfg mcpConfig, method string) *httptest.ResponseRecorder {
		_, mount := buildMCP(cfg, slog.New(slog.DiscardHandler), ws, &workspace.StaticResolver{Workspace: *ws},
			&workspace.MemoryAccessTokenStore{}, &workspace.StaticMemberDirectory{}, core.UserAuth{}, mcpserver.Backends{}, nil)
		mux := http.NewServeMux()
		mount(mux)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(method, "/.well-known/oauth-authorization-server", nil))
		return rec
	}
	if rec := get(mcpConfig{Enabled: true, APIURL: "https://api.example.com"}, http.MethodGet); rec.Code != http.StatusNotFound {
		t.Errorf("OAuth off: %d, want 404", rec.Code)
	}
	on := mcpConfig{Enabled: true, APIURL: "https://api.example.com", IntrospectionClientID: "id", IntrospectionClientSecret: "s", AllowedClients: []string{"client"}}
	rec := get(on, http.MethodGet)
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("OAuth on: %d %q", rec.Code, rec.Header().Get("Content-Type"))
	}
	var m map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"issuer":                                "https://auth.example.com",
		"authorization_endpoint":                "https://auth.example.com/login/oauth/authorize",
		"token_endpoint":                        "https://auth.example.com/api/login/oauth/access_token",
		"jwks_uri":                              "https://auth.example.com/.well-known/jwks",
		"client_id_metadata_document_supported": true,
	}
	for k, v := range want {
		if m[k] != v {
			t.Errorf("%s = %v, want %v", k, m[k], v)
		}
	}
	for k, v := range map[string][]any{
		"token_endpoint_auth_methods_supported": {"none"},
		"code_challenge_methods_supported":      {"S256"},
		"response_types_supported":              {"code"},
		"grant_types_supported":                 {"authorization_code", "refresh_token"},
		"scopes_supported":                      {"workspace:read", "workspace:write"},
	} {
		if got, _ := m[k].([]any); !slices.Equal(got, v) {
			t.Errorf("%s = %v, want %v", k, m[k], v)
		}
	}
	if _, ok := m["registration_endpoint"]; ok {
		t.Errorf("registration_endpoint advertised: %v", m["registration_endpoint"])
	}
	if rec := get(on, http.MethodPost); rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST: %d, want 405", rec.Code)
	}
}

// The bootstrap document advertises OAuth sign-in exactly when /mcp accepts
// it: enabled, fully configured, and with a workspace identity.
func TestAdvertiseMCPOAuthFollowsWiring(t *testing.T) {
	full := &workspace.Workspace{Slug: "acme", CasdoorOrg: "acme", CasdoorIssuer: "https://auth.example.com"}
	oauth := mcpConfig{Enabled: true, APIURL: "https://api.example.com", IntrospectionClientID: "id", IntrospectionClientSecret: "s", AllowedClients: []string{"client"}}
	cases := []struct {
		name string
		cfg  mcpConfig
		ws   *workspace.Workspace
		want bool
	}{
		{"configured", oauth, full, true},
		{"MCP off", func() mcpConfig { c := oauth; c.Enabled = false; return c }(), full, false},
		{"no allowed clients", func() mcpConfig { c := oauth; c.AllowedClients = nil; return c }(), full, false},
		{"no introspection secret", func() mcpConfig { c := oauth; c.IntrospectionClientSecret = ""; return c }(), full, false},
		{"no organization", oauth, &workspace.Workspace{Slug: "acme", CasdoorIssuer: "https://auth.example.com"}, false},
	}
	for _, tc := range cases {
		doc := server.BootstrapFromWorkspace(tc.ws, "console", false, false)
		tc.cfg.advertise(doc, tc.ws)
		if doc.Capabilities.MCPOAuth != tc.want || (len(doc.MCPOAuthClients) > 0) != tc.want {
			t.Errorf("%s: mcp_oauth = %v, clients = %v; want %v", tc.name, doc.Capabilities.MCPOAuth, doc.MCPOAuthClients, tc.want)
		}
		if doc.Capabilities.MCP != tc.cfg.Enabled {
			t.Errorf("%s: mcp = %v, want %v", tc.name, doc.Capabilities.MCP, tc.cfg.Enabled)
		}
	}
}
