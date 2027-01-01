package mcpserver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/auth"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

// The MCP endpoint is an OAuth 2.1 resource server in the MCP sense: it
// accepts a bearer token, answers 401 with a WWW-Authenticate challenge that
// points at its RFC 9728 metadata, and never issues tokens itself. Two kinds
// of bearer are accepted:
//
//   - workspace access tokens (ftw_…), minted through AccessTokenService and
//     carrying explicit scopes;
//   - OAuth access tokens the workspace's own Casdoor issued FOR THIS
//     RESOURCE: requested with resource=<the /mcp URL> (RFC 8707), so their
//     aud is that URL. This is what a hosted client such as claude.ai
//     presents after the person signs in. Each is also confirmed with
//     Casdoor (token introspection), so a revoked token or a disabled person
//     stops working within the introspection cache's lifetime, not at the
//     token's expiry.
//
// Any other JWT — the Console's sign-in token included — is refused: its
// audience is some client ID, not this resource, and a resource server must
// not accept a token minted for someone else.

// PATAuthenticator verifies a workspace access token.
type PATAuthenticator interface {
	AuthenticateAccessToken(ctx context.Context, secret string) (*workspace.AccessToken, error)
}

// ResourceTokenAuthenticator verifies an OAuth access token issued for this
// resource. core.ResourceTokenAuth implements it.
type ResourceTokenAuthenticator interface {
	Authenticate(ctx context.Context, token string) (core.ResourceIdentity, error)
}

// Introspector asks the authorization server whether a token is still active.
// casdoor.Introspector implements it.
type Introspector interface {
	Active(ctx context.Context, token string) (bool, error)
}

// OAuth enables OAuth access tokens at /mcp. Tokens and Introspector are
// required.
type OAuth struct {
	Tokens       ResourceTokenAuthenticator
	Introspector Introspector
	// Logger receives why a token could not be confirmed (Casdoor down,
	// wrong introspection client); the client only sees a 500. Optional.
	Logger *slog.Logger
}

func (o *OAuth) enabled() bool { return o != nil && o.Tokens != nil && o.Introspector != nil }

// Caller is who an MCP request acts as, stored in auth.TokenInfo.Extra.
type Caller struct {
	UserID  core.UserID
	Profile core.TokenProfile
	// Via names the credential, never the secret: "access token
	// ftw_1a2b3c4d… (laptop)" or "OAuth client
	// https://claude.ai/oauth/mcp-oauth-client-metadata".
	Via string
	// Actor is who the call is, as the audit trail records it.
	Actor workspace.AuditActor
	// Rate is whose rate budgets a call spends.
	Rate workspace.RateCaller
}

const callerKey = "fairtier.caller"

func callerFromTokenInfo(ti *auth.TokenInfo) (Caller, bool) {
	if ti == nil || ti.Extra == nil {
		return Caller{}, false
	}
	c, ok := ti.Extra[callerKey].(Caller)
	return c, ok && c.UserID != ""
}

func hasScope(ti *auth.TokenInfo, scope string) bool {
	return ti != nil && workspace.HasAccessScope(ti.Scopes, scope)
}

// NewTokenVerifier returns the auth.TokenVerifier /mcp authenticates with.
// pats may be nil, which disables access tokens; oauth may be nil (or
// incomplete), which disables OAuth access tokens.
func NewTokenVerifier(pats PATAuthenticator, oauth *OAuth) auth.TokenVerifier {
	return func(ctx context.Context, token string, _ *http.Request) (*auth.TokenInfo, error) {
		if workspace.LooksLikeAccessToken(token) {
			return verifyPAT(ctx, pats, token)
		}
		return verifyOAuth(ctx, oauth, token)
	}
}

func verifyPAT(ctx context.Context, pats PATAuthenticator, token string) (*auth.TokenInfo, error) {
	if pats == nil {
		return nil, fmt.Errorf("%w: access tokens are not enabled", auth.ErrInvalidToken)
	}
	t, err := pats.AuthenticateAccessToken(ctx, token)
	if errors.Is(err, workspace.ErrInvalidAccessToken) {
		return nil, fmt.Errorf("%w: unknown, revoked or expired access token", auth.ErrInvalidToken)
	}
	if err != nil {
		// A store outage: a 500, so the client retries rather than
		// discarding a token that may be perfectly good.
		return nil, errors.New("access token verification is unavailable")
	}
	// A manage token is a machine's credential for the ConnectRPC API, and
	// never an agent's: /mcp refuses it outright rather than serving it
	// with no tools.
	if t.HasScope(workspace.ScopeWorkspaceManage) {
		return nil, fmt.Errorf("%w: a workspace:manage token is for the API, not /mcp; create a workspace:read or workspace:write token", auth.ErrInvalidToken)
	}
	// So is an inspect token: read-only does not make it an agent's.
	if t.HasScope(workspace.ScopeWorkspaceInspect) {
		return nil, fmt.Errorf("%w: a workspace:inspect token is for the API, not /mcp; create a workspace:read or workspace:write token", auth.ErrInvalidToken)
	}
	// Principal: the owner for a person's token, the token's own
	// principal for a workspace-owned one.
	caller := Caller{
		UserID: t.Principal(),
		// No profile claims: the token row is not an identity document.
		// Commit attribution falls back to the platform identity, and
		// the commit's trailer names the token instead (see Caller.Via).
		Profile: core.TokenProfile{Subject: string(t.Principal())},
		Via:     fmt.Sprintf("access token %s… (%s)", t.Prefix, t.Name),
		Actor: workspace.AuditActor{
			Kind: workspace.AuditActorPerson, ID: string(t.UserSub),
			CredentialKind: workspace.AuditCredAccessToken, CredentialID: t.ID,
			CredentialLabel: fmt.Sprintf("access token %s… (%s)", t.Prefix, t.Name),
			Client:          workspace.AuditClientMCP,
		},
		Rate: workspace.AccessTokenRateCaller(t, workspace.RateSurfaceMCP),
	}
	if t.WorkspaceOwned() {
		caller.Actor.Kind, caller.Actor.ID, caller.Actor.Label = workspace.AuditActorToken, string(t.Principal()), t.Name
	}
	return &auth.TokenInfo{
		Scopes:     slices.Clone(t.Scopes),
		Expiration: t.ExpiresAt,
		UserID:     string(t.Principal()),
		Extra:      map[string]any{callerKey: caller},
	}, nil
}

func verifyOAuth(ctx context.Context, oauth *OAuth, token string) (*auth.TokenInfo, error) {
	if !oauth.enabled() {
		return nil, fmt.Errorf("%w: only workspace access tokens (ftw_…) are accepted here", auth.ErrInvalidToken)
	}
	id, err := oauth.Tokens.Authenticate(ctx, token)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", auth.ErrInvalidToken, err)
	}
	// A workspace-owned access token's principal comes from its row only.
	if workspace.IsTokenPrincipal(id.UserID) {
		return nil, fmt.Errorf("%w: invalid subject", auth.ErrInvalidToken)
	}
	active, err := oauth.Introspector.Active(ctx, token)
	if err != nil {
		// Casdoor unreachable or misconfigured: a 500, so the client
		// retries rather than discarding a token that may be good. Never
		// treated as active.
		if oauth.Logger != nil {
			oauth.Logger.WarnContext(ctx, "MCP OAuth token could not be confirmed with the authorization server", "err", err, "client", id.ClientID)
		}
		return nil, errors.New("token verification is unavailable")
	}
	if !active {
		// Usually a revoked token or a disabled person. Every token being
		// inactive points at the introspection client instead: Casdoor
		// checks the signature with that client's own cert.
		if oauth.Logger != nil {
			oauth.Logger.InfoContext(ctx, "MCP OAuth token is not active at the authorization server", "client", id.ClientID, "user", string(id.UserID))
		}
		return nil, fmt.Errorf("%w: token revoked or expired, or its account is disabled", auth.ErrInvalidToken)
	}
	return &auth.TokenInfo{
		Scopes:     workspaceScopes(id.Scopes),
		Expiration: id.ExpiresAt,
		UserID:     string(id.UserID),
		Extra: map[string]any{callerKey: Caller{
			UserID:  id.UserID,
			Profile: id.Profile,
			Via:     "OAuth client " + id.ClientID,
			// There is no MCP session to record: /mcp is stateless. The
			// grant (the client) is the closest thing.
			Actor: workspace.AuditActor{
				Kind: workspace.AuditActorPerson, ID: string(id.UserID), Label: server.ProfileLabel(id.Profile),
				CredentialKind: workspace.AuditCredOAuthGrant, CredentialID: id.ClientID,
				CredentialLabel: "OAuth client " + id.ClientID,
				Client:          workspace.AuditClientMCP,
			},
			Rate: workspace.OAuthRateCaller(id.ClientID, id.UserID, workspace.RateSurfaceMCP),
		}},
	}, nil
}

// workspaceScopes keeps the scopes this resource understands. A token the
// client asked for without either carries none, and is refused with
// insufficient_scope.
func workspaceScopes(scopes []string) []string {
	var out []string
	for _, s := range scopes {
		if (s == workspace.ScopeWorkspaceRead || s == workspace.ScopeWorkspaceWrite) && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out
}

// requireAllowedOrigin implements the MCP transport's Origin rule: a request
// that carries an Origin must come from an allowed one, or a web page the
// person happens to visit could drive their local agent's token (DNS
// rebinding and plain cross-site POSTs alike). Requests without an Origin —
// every native MCP client — pass. The allowlist is the API's own CORS list,
// so the only browser origin admitted is the workspace Console's.
func requireAllowedOrigin(allowed []string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := r.Header.Get("Origin")
		if origin != "" && !slices.ContainsFunc(allowed, func(a string) bool { return strings.EqualFold(a, origin) }) {
			http.Error(w, "origin not allowed", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}
