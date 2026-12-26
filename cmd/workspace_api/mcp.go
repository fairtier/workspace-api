package main

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"
	"unicode"

	"github.com/fairtier/workspace-api/casdoor"
	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/duckflight"
	"github.com/fairtier/workspace-api/mcpserver"
	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/version"
	"github.com/fairtier/workspace-api/workspace"
)

// mcpConfig is the MCP endpoint's env:
//
//	MCP_ENABLED=true   serve /mcp and AccessTokenService (off by default)
//	WORKSPACE_API_URL  this API's public base URL, from which the MCP
//	                   resource identifier (<url>/mcp) is derived. Defaults
//	                   to https://api.<customer domain>.
//	MCP_REQUIRE_READONLY_ENGINE=false
//	                   let agent SQL fall back to the read-write engine
//	                   behind the lexical guard alone when DuckFlight has no
//	                   read-only session. Unset (or any other value), agent
//	                   SQL is refused then: the guard is defence in depth,
//	                   not a boundary.
//	MCP_QUERY_TIMEOUT  how long one agent statement may run (a Go duration,
//	                   default 30s, at most server.MaxStatementTimeout, the
//	                   Console's own bound); DuckFlight cancels the query on
//	                   it. An invalid value is logged and the default used.
//	MCP_OAUTH_INTROSPECTION_CLIENT_ID / _SECRET
//	                   a Casdoor client pair (tag it "dcr": introspection
//	                   is all it needs) with which /mcp asks Casdoor whether
//	                   an OAuth access token is still active. Both set turns
//	                   OAuth sign-in for MCP clients on; unset, /mcp accepts
//	                   access tokens (ftw_…) only.
//	MCP_OAUTH_ALLOWED_CLIENTS
//	                   the OAuth clients whose tokens /mcp accepts (the azp
//	                   claim), separated by commas or spaces: the clients
//	                   registered for it on purpose, e.g. claude.ai's
//	                   https://claude.ai/oauth/mcp-oauth-client-metadata.
//	                   Required for OAuth sign-in: unset, /mcp accepts
//	                   access tokens (ftw_…) only.
//	MCP_OAUTH_INTROSPECTION_URL
//	                   Casdoor's introspection endpoint. Defaults to
//	                   <WORKSPACE_CASDOOR_ISSUER>/api/login/oauth/introspect;
//	                   on a box, the in-cluster address (as AUTH_JWKS_URL).
//	WORKSPACE_CASDOOR_DIAL_URL
//	                   the Casdoor base URL this process dials to read the
//	                   workspace's members, with which every access token's
//	                   owner is checked on use. Defaults to
//	                   WORKSPACE_CASDOOR_ISSUER; on a box, the in-cluster
//	                   address (as AUTH_JWKS_URL). The credential is the
//	                   workspace's Casdoor admin pair
//	                   (WORKSPACE_OIDC_CLIENT_ID/_SECRET); without it every
//	                   access token is refused.
//
// The read-only DuckFlight credential itself
// (WORKSPACE_DUCKFLIGHT_READONLY_AUTH_TOKEN) is a workspace fact, read with
// the other WORKSPACE_DUCKFLIGHT_* env in loadStaticWorkspace.
type mcpConfig struct {
	Enabled               bool
	APIURL                string
	RequireReadOnlyEngine bool
	// QueryTimeout bounds each agent statement; queryTimeoutProblem says why
	// MCP_QUERY_TIMEOUT was not taken, for buildMCPQuery to log.
	QueryTimeout        time.Duration
	queryTimeoutProblem string

	CasdoorDialURL string

	IntrospectionURL          string
	IntrospectionClientID     string
	IntrospectionClientSecret string
	AllowedClients            []string
}

// defaultMCPQueryTimeout is the agent's statement limit without
// MCP_QUERY_TIMEOUT: half the Console's, enough for an aggregate over a
// workspace-sized table, short enough that an agent's runaway scan (or a loop
// of them) gives the engine back to people quickly.
const defaultMCPQueryTimeout = 30 * time.Second

// loadQueryTimeout reads MCP_QUERY_TIMEOUT, and why it was not taken.
func loadQueryTimeout(v string) (time.Duration, string) {
	v = strings.TrimSpace(v)
	if v == "" {
		return defaultMCPQueryTimeout, ""
	}
	d, err := time.ParseDuration(v)
	switch {
	case err != nil || d <= 0:
		return defaultMCPQueryTimeout, fmt.Sprintf("MCP_QUERY_TIMEOUT=%q is not a positive duration (e.g. 30s); using %s", v, defaultMCPQueryTimeout)
	case d > server.MaxStatementTimeout:
		return server.MaxStatementTimeout, fmt.Sprintf("MCP_QUERY_TIMEOUT=%q is longer than the Console's own %s; using that", v, server.MaxStatementTimeout)
	}
	return d, ""
}

func loadMCPConfig(getenv func(string) string, ws *workspace.Workspace) mcpConfig {
	queryTimeout, queryTimeoutProblem := loadQueryTimeout(getenv("MCP_QUERY_TIMEOUT"))
	return mcpConfig{
		QueryTimeout:          queryTimeout,
		queryTimeoutProblem:   queryTimeoutProblem,
		Enabled:               getenv("MCP_ENABLED") == "true",
		APIURL:                strings.TrimSuffix(cmp.Or(getenv("WORKSPACE_API_URL"), "https://api."+ws.CustomerDomain), "/"),
		RequireReadOnlyEngine: getenv("MCP_REQUIRE_READONLY_ENGINE") != "false",
		CasdoorDialURL: strings.TrimSuffix(cmp.Or(strings.TrimSpace(getenv("WORKSPACE_CASDOOR_DIAL_URL")),
			ws.CasdoorIssuer), "/"),
		IntrospectionURL: cmp.Or(strings.TrimSpace(getenv("MCP_OAUTH_INTROSPECTION_URL")),
			strings.TrimSuffix(ws.CasdoorIssuer, "/")+"/api/login/oauth/introspect"),
		// Trimmed: these come from Kubernetes Secrets (see loadStaticWorkspace).
		IntrospectionClientID:     strings.TrimSpace(getenv("MCP_OAUTH_INTROSPECTION_CLIENT_ID")),
		IntrospectionClientSecret: strings.TrimSpace(getenv("MCP_OAUTH_INTROSPECTION_CLIENT_SECRET")),
		AllowedClients: strings.FieldsFunc(getenv("MCP_OAUTH_ALLOWED_CLIENTS"), func(r rune) bool {
			return r == ',' || unicode.IsSpace(r)
		}),
	}
}

// oauthEnabled reports whether /mcp accepts OAuth access tokens: only with
// a client pair to confirm them with, because a JWT alone cannot say that
// it was revoked or that its person was disabled, and with the clients whose
// tokens it may accept, because the audience alone does not say who holds
// the token (core.ResourceTokenAuth.AllowedClients).
func (c mcpConfig) oauthEnabled() bool {
	return c.IntrospectionClientID != "" && c.IntrospectionClientSecret != "" && len(c.AllowedClients) > 0
}

// oauthIncomplete says what is missing when OAuth sign-in was half
// configured, and is empty when it is complete or not configured at all.
func (c mcpConfig) oauthIncomplete() string {
	switch {
	case c.IntrospectionClientID == "" && c.IntrospectionClientSecret == "":
		return ""
	case c.IntrospectionClientID == "" || c.IntrospectionClientSecret == "":
		return "set both MCP_OAUTH_INTROSPECTION_CLIENT_ID and MCP_OAUTH_INTROSPECTION_CLIENT_SECRET"
	case len(c.AllowedClients) == 0:
		return "set MCP_OAUTH_ALLOWED_CLIENTS to the OAuth clients whose tokens /mcp accepts"
	}
	return ""
}

// oauthServed reports whether /mcp actually accepts OAuth access tokens:
// configured, and with a workspace issuer and organization to pin them to
// (buildMCP refuses OAuth without them).
func (c mcpConfig) oauthServed(ws *workspace.Workspace) bool {
	return c.oauthEnabled() && ws.CasdoorIssuer != "" && ws.CasdoorOrg != ""
}

// endpointURL is the MCP endpoint's public URL.
func (c mcpConfig) endpointURL() string { return c.APIURL + mcpserver.Path }

// advertise puts the endpoint in the bootstrap document while it is served,
// and OAuth sign-in with its clients while /mcp accepts it.
func (c mcpConfig) advertise(doc *server.WorkspaceBootstrap, ws *workspace.Workspace) {
	if !c.Enabled {
		return
	}
	doc.AdvertiseMCP(c.endpointURL())
	if c.oauthServed(ws) {
		doc.AdvertiseMCPOAuth(c.AllowedClients)
	}
}

// buildMCPQuery is the QueryServer behind the MCP SQL tools: the Console's
// handlers, but every statement in a DuckFlight read-only session (see
// server.ReadOnlySessions). The Console keeps its own read-write instance.
func buildMCPQuery(cfg mcpConfig, logger *slog.Logger, resolver workspace.Resolver, client *duckflight.Client) *server.QueryServer {
	if cfg.Enabled && cfg.queryTimeoutProblem != "" {
		logger.Warn("invalid MCP_QUERY_TIMEOUT: " + cfg.queryTimeoutProblem)
	}
	return &server.QueryServer{
		Workspaces:       resolver,
		Executor:         client,
		ReadOnly:         &server.ReadOnlySessions{Strict: cfg.RequireReadOnlyEngine, Prober: client, Logger: logger},
		StatementTimeout: cmp.Or(cfg.QueryTimeout, defaultMCPQueryTimeout),
	}
}

// sqlSafety reports q's mode in the shape workspace_status serves.
func sqlSafety(q *server.QueryServer) func(context.Context) mcpserver.SQLSafety {
	return func(ctx context.Context) mcpserver.SQLSafety {
		s := toSQLSafety(q.AgentSQLMode(ctx))
		s.StatementTimeoutSeconds = q.Timeout().Seconds()
		return s
	}
}

func toSQLSafety(mode server.AgentSQLMode, detail string) mcpserver.SQLSafety {
	by := string(mode)
	if mode.EngineEnforced() {
		by = "engine"
	}
	return mcpserver.SQLSafety{EnforcedBy: by, Mode: string(mode), Detail: detail}
}

// logAgentSQLMode says at startup what keeps agent SQL read-only. It asks the
// engine, so it runs in the background: an engine that is still starting
// must not hold up this one. The engine is asked again later anyway — this
// line is for the operator, not a decision.
// Nothing is logged while MCP is disabled.
func logAgentSQLMode(ctx context.Context, cfg mcpConfig, logger *slog.Logger, q *server.QueryServer, ws *workspace.Workspace) {
	if !cfg.Enabled {
		return
	}
	strict := cfg.RequireReadOnlyEngine
	mode, detail := q.ProbeAgentSQLMode(ctx, ws)
	switch {
	case mode.EngineEnforced():
		logger.Info("MCP agent SQL is engine-enforced read-only (DuckFlight read-only session, behind the lexical guard)", "mode", string(mode), "statement_timeout", q.Timeout().String())
	case mode == server.AgentSQLUnknown:
		logger.Warn("MCP agent SQL mode unknown at startup; it is decided per statement once the query engine answers", "detail", detail, "require_readonly_engine", strict)
	default:
		// The downgrade itself was logged by ReadOnlySessions; this line
		// states the startup result in the same words for every mode.
		logger.Warn("MCP agent SQL is NOT engine-enforced read-only", "mode", string(mode), "detail", detail, "require_readonly_engine", strict)
	}
}

// buildMCP wires the MCP endpoint and the token service it authenticates
// with. Both exist only when MCP_ENABLED=true: the returned AccessTokenServer
// is then mounted with the rest of the workspace plane, and mount adds /mcp
// plus its protected-resource metadata. Disabled, the server is nil (not
// mounted) and mount does nothing.
//
// The token service also authenticates workspace:manage tokens on the
// ConnectRPC services (server.NewWorkspaceAuthInterceptor), never on the RPCs
// that manage tokens, users or roles — what keeps a leaked access token from
// minting its successors. /mcp refuses manage tokens, and accepts no sign-in
// token: besides its own access tokens it takes only OAuth access tokens the
// workspace's Casdoor issued for the /mcp resource itself (when configured).
func buildMCP(cfg mcpConfig, logger *slog.Logger, ws *workspace.Workspace, resolver workspace.Resolver,
	tokens workspace.AccessTokenStore, members workspace.MemberDirectory, userAuth core.UserAuth, backends mcpserver.Backends, origins []string,
) (*server.AccessTokenServer, func(*http.ServeMux)) {
	if !cfg.Enabled {
		logger.Info("MCP endpoint disabled (MCP_ENABLED is not true)")
		return nil, func(*http.ServeMux) {}
	}
	if ws.OIDCClientID == "" || ws.OIDCClientSecret == "" || ws.CasdoorOrg == "" {
		logger.Error("access tokens will all be refused: the workspace's Casdoor admin pair (WORKSPACE_OIDC_CLIENT_ID/_SECRET) is not set, so a token's owner cannot be checked")
	}
	pats := &workspace.AccessTokenService{
		Workspaces: resolver,
		Tokens:     tokens,
		// The one directory (and its cache) every administrator check and
		// MemberService.WhoAmI ask, so they agree on who is one.
		Members: members,
		Logger:  logger,
	}
	opts := mcpserver.Options{
		ResourceURL:    cfg.endpointURL(),
		AllowedOrigins: origins,
		Version:        version.Binary(),
		Logger:         logger,
	}
	var oauth *mcpserver.OAuth
	switch {
	case cfg.oauthEnabled() && !cfg.oauthServed(ws):
		logger.Error("MCP OAuth sign-in disabled: the workspace has no Casdoor issuer or organization")
	case cfg.oauthEnabled():
		oauth = &mcpserver.OAuth{
			Tokens: core.ResourceTokenAuth{
				JWKS:           userAuth.JWKS,
				Issuer:         ws.CasdoorIssuer,
				Resource:       opts.ResourceURL,
				Organization:   ws.CasdoorOrg,
				AllowedClients: cfg.AllowedClients,
			},
			Introspector: &casdoor.Introspector{
				URL:          cfg.IntrospectionURL,
				ClientID:     cfg.IntrospectionClientID,
				ClientSecret: cfg.IntrospectionClientSecret,
			},
			Logger: logger,
		}
		// Advertised only when its tokens are accepted: a client that finds
		// an authorization server here runs a sign-in.
		opts.AuthorizationServers = []string{ws.CasdoorIssuer}
		logger.Info("MCP OAuth sign-in enabled", "authorization_server", ws.CasdoorIssuer, "introspection", cfg.IntrospectionURL, "clients", cfg.AllowedClients)
	case cfg.oauthIncomplete() != "":
		logger.Error("MCP OAuth sign-in disabled: " + cfg.oauthIncomplete())
	default:
		logger.Info("MCP OAuth sign-in disabled (MCP_OAUTH_INTROSPECTION_CLIENT_ID/SECRET not set); /mcp accepts access tokens only")
	}
	opts.Verifier = mcpserver.NewTokenVerifier(pats, oauth)
	logger.Info("MCP endpoint enabled", "resource", opts.ResourceURL, "oauth", oauth != nil, "require_readonly_engine", cfg.RequireReadOnlyEngine)
	return &server.AccessTokenServer{Service: pats}, func(mux *http.ServeMux) {
		mcpserver.Register(mux, backends, opts)
	}
}
