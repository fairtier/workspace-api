package main

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

// accessTokensConfig is the access-token service's env:
//
//	ACCESS_TOKENS_ENABLED=true  serve access_token.v1.AccessTokenService and
//	                            let the ConnectRPC API accept workspace:manage
//	                            tokens (off by default). MCP_ENABLED=true turns
//	                            it on too: /mcp authenticates with these
//	                            tokens, so it cannot be served without them.
//
// Tokens are a workspace capability of their own, not a part of MCP: a
// script, a CI job or the Terraform provider calls the API with a
// workspace:manage token, and a workspace that serves no agents still needs
// them (docs/mcp.md § "Access tokens without MCP").
type accessTokensConfig struct {
	// Requested is ACCESS_TOKENS_ENABLED=true.
	Requested bool
	// RefusedExplicitly is ACCESS_TOKENS_ENABLED=false, which MCP overrides.
	RefusedExplicitly bool
}

func loadAccessTokensConfig(getenv func(string) string) accessTokensConfig {
	v := strings.TrimSpace(getenv("ACCESS_TOKENS_ENABLED"))
	return accessTokensConfig{Requested: v == "true", RefusedExplicitly: v == "false"}
}

// served reports whether the token service runs: asked for, or needed by MCP.
func (c accessTokensConfig) served(mcp mcpConfig) bool {
	return c.Requested || mcp.Enabled
}

// buildAccessTokens wires the access-token service when it is served, else
// returns nil: then AccessTokenService is not mounted, the bootstrap document
// says capabilities.access_tokens false, and the ConnectRPC API refuses every
// access token (apiTokens).
//
// Every rule the service keeps holds whichever switch turned it on: a token's
// owner must still be an active member (members, the one directory every
// administrator check asks), only administrators mint and revoke the
// workspace's tokens, scopes decide the surface, and the RPCs that manage
// tokens take a sign-in only.
func buildAccessTokens(cfg accessTokensConfig, mcp mcpConfig, logger *slog.Logger, ws *workspace.Workspace,
	resolver workspace.Resolver, tokens workspace.AccessTokenStore, members workspace.MemberDirectory,
) *server.AccessTokenServer {
	if !cfg.served(mcp) {
		logger.Info("access tokens disabled (neither ACCESS_TOKENS_ENABLED nor MCP_ENABLED is true): the API refuses every access token")
		return nil
	}
	if cfg.RefusedExplicitly {
		logger.Warn("ACCESS_TOKENS_ENABLED=false is overridden by MCP_ENABLED=true: /mcp authenticates with access tokens, so the token service is served")
	}
	if ws.OIDCClientID == "" || ws.OIDCClientSecret == "" || ws.CasdoorOrg == "" {
		logger.Error("access tokens will all be refused: the workspace's Casdoor admin pair (WORKSPACE_OIDC_CLIENT_ID/_SECRET) is not set, so a token's owner cannot be checked")
	}
	logger.Info("access tokens enabled", "mcp", mcp.Enabled)
	return &server.AccessTokenServer{Service: &workspace.AccessTokenService{
		Workspaces: resolver,
		Tokens:     tokens,
		// The one directory (and its cache) every administrator check and
		// MemberService.WhoAmI ask, so they agree on who is one.
		Members: members,
		Logger:  logger,
	}}
}

// advertiseAccessTokens puts capabilities.access_tokens in the bootstrap
// document while the token service is served (tokens non-nil), whichever
// switch turned it on.
func advertiseAccessTokens(doc *server.WorkspaceBootstrap, tokens *server.AccessTokenServer) {
	if tokens != nil {
		doc.AdvertiseAccessTokens()
	}
}

// startTokenExpiryReminder reminds the workspace's administrators, in the
// bell and through the failure webhook (alerts), 14 and 3 days before a
// workspace-owned token expires, while the token service is served (tokens
// non-nil): such a token is usually held by a machine nobody watches
// (docs/mcp.md § "Tokens the workspace owns").
//
// It runs in sweeps, so shutdown waits for a pass's alert (sweepStopTimeout)
// as for a stuck-run sweep's.
func startTokenExpiryReminder(ctx context.Context, sweeps *sync.WaitGroup, tokens *server.AccessTokenServer, slug string,
	store workspace.AccessTokenStore, bell workspace.OnceNotifier, alerts workspace.TokenExpiryAlerter, logger *slog.Logger,
) {
	if tokens == nil {
		return
	}
	interval := loadDurationEnv("TOKEN_EXPIRY_REMINDER_INTERVAL", time.Hour)
	if interval <= 0 {
		logger.Warn("TOKEN_EXPIRY_REMINDER_INTERVAL is not positive: no reminder before a workspace-owned token expires")
		return
	}
	r := &workspace.TokenExpiryReminder{Slug: slug, Tokens: store, Notifications: bell, Alerts: alerts, Logger: logger}
	sweeps.Go(func() { r.Run(ctx, interval) })
}
