package mcpserver

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/fairtier/workspace-api/workspace"
)

// Tokens /mcp must refuse although the workspace's own Casdoor signed them.
func TestMCP_OAuthRefusesTokensNotForThisResource(t *testing.T) {
	env := newTestEnv(t)
	resource := env.srv.URL + Path
	with := func(k string, v any) string {
		c := env.oauthClaims("customer-acme/alice", "workspace:read workspace:write")
		if v == nil {
			delete(c, k)
		} else {
			c[k] = v
		}
		return env.sign(c)
	}
	for name, token := range map[string]string{
		// The Console's sign-in token: same issuer and person, but its
		// audience is the Console's client ID.
		"console sign-in token": env.sign(jwt.MapClaims{
			"iss": testIssuer, "aud": []string{"console-client-id"}, "sub": "customer-acme/alice", "owner": testOrg,
			"exp": time.Now().Add(time.Hour).Unix(), "tokenType": "access-token", "preferred_username": "alice",
		}),
		"no audience":          with("aud", nil),
		"another resource":     with("aud", []string{"https://api.other.test/mcp"}),
		"refresh token":        with("tokenType", "refresh-token"),
		"id token":             with("tokenType", "id-token"),
		"another organization": with("owner", "built-in"),
		"another issuer":       with("iss", "https://auth.other.test"),
		"expired":              with("exp", time.Now().Add(-time.Minute).Unix()),
		"resource + slash":     with("aud", []string{resource + "/"}),
		// Issued for this resource to a client nobody chose, e.g. one
		// registered on the Casdoor by a stranger.
		"client not allowed": with("azp", "f2c1d9a0b7e4c3a8d6e5"),
		"no client":          with("azp", nil),
		// Casdoor asked for no consent for this scope string (it splits on
		// spaces only); read with commas it would mean write.
		"comma-joined scopes": with("scope", "workspace:read,workspace:write"),
	} {
		resp := post(t, resource, token, nil)
		if resp.StatusCode != http.StatusUnauthorized || !strings.Contains(resp.Header.Get("WWW-Authenticate"), `error="invalid_token"`) {
			t.Errorf("%s: status %d, WWW-Authenticate %q; want 401 invalid_token", name, resp.StatusCode, resp.Header.Get("WWW-Authenticate"))
		}
	}
	if env.introspect.calls != 0 {
		t.Errorf("introspected %d tokens that failed local verification; want 0", env.introspect.calls)
	}
}

// A token Casdoor no longer calls active — revoked, or its person disabled
// or deleted — is refused although it has not expired.
func TestMCP_OAuthIntrospection(t *testing.T) {
	env := newTestEnv(t)
	token := env.oauth("customer-acme/alice", "workspace:read")
	if resp := post(t, env.srv.URL+Path, token, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("active token: status %d", resp.StatusCode)
	}

	env.introspect.deactivate(token)
	resp := post(t, env.srv.URL+Path, token, nil)
	if resp.StatusCode != http.StatusUnauthorized || !strings.Contains(resp.Header.Get("WWW-Authenticate"), `error="invalid_token"`) {
		t.Errorf("inactive token: status %d, WWW-Authenticate %q; want 401 invalid_token", resp.StatusCode, resp.Header.Get("WWW-Authenticate"))
	}

	// Casdoor unreachable: neither accepted nor called invalid (the client
	// would throw a good token away), a 500.
	env.introspect.err = errors.New("connection refused")
	other := env.oauth("customer-acme/alice", "workspace:read")
	if resp := post(t, env.srv.URL+Path, other, nil); resp.StatusCode != http.StatusInternalServerError {
		t.Errorf("introspection down: status %d, want 500", resp.StatusCode)
	}
}

// A token whose scope claim names neither workspace scope (a client that
// asked only for openid, say) is authenticated but refused with
// insufficient_scope, naming the scopes to ask for.
func TestMCP_OAuthInsufficientScope(t *testing.T) {
	env := newTestEnv(t)
	for _, scope := range []string{"", "openid offline_access", "workspace:admin"} {
		resp := post(t, env.srv.URL+Path, env.oauth("customer-acme/alice", scope), nil)
		got := resp.Header.Get("WWW-Authenticate")
		if resp.StatusCode != http.StatusForbidden || !strings.Contains(got, `error="insufficient_scope"`) ||
			!strings.Contains(got, `scope="workspace:read workspace:write"`) || !strings.Contains(got, "resource_metadata=") {
			t.Errorf("scope %q: status %d, WWW-Authenticate %q", scope, resp.StatusCode, got)
		}
	}
}

// The 401 a client starts sign-in from carries no scope hint, so the client
// asks for the metadata's scopes_supported — read and write — rather than
// only the minimum.
func TestMCP_ChallengeHasNoScopeHint(t *testing.T) {
	env := newTestEnv(t)
	got := post(t, env.srv.URL+Path, "", nil).Header.Get("WWW-Authenticate")
	if strings.Contains(got, "scope=") {
		t.Errorf("WWW-Authenticate = %q, want no scope parameter", got)
	}
}

// Commits made through an OAuth token name the client, as commits made
// through an access token name the token.
func TestMCP_OAuthCommitTrailerNamesClient(t *testing.T) {
	env := newTestEnv(t)
	s := env.connect(t, env.oauth("customer-acme/alice", "workspace:write"))
	res := call(t, s, "write_repo_file", map[string]any{
		"repo": "transformations", "path": "models/new.sql", "content": "select 1", "message": "add model",
	})
	if res.IsError {
		t.Fatalf("write_repo_file: %s", text(res))
	}
	ev := env.fake.scopes[len(env.fake.scopes)-1]
	if ev == nil || ev.Actor.CredentialKind != workspace.AuditCredOAuthGrant || ev.Actor.CredentialID != testClient ||
		ev.Actor.Via() != "mcp, OAuth client "+testClient {
		t.Errorf("PutFile ran under event %+v, want one naming the client", ev)
	}
	for _, c := range env.fake.callers {
		if c != "customer-acme/alice" {
			t.Errorf("backend saw caller %q", c)
		}
	}
}

// Without OAuth configured only access tokens get in, and the metadata names
// no authorization server, so no client runs a sign-in that cannot succeed.
func TestMCP_OAuthDisabled(t *testing.T) {
	_, sign := testJWKS(t)
	pats := &workspace.AccessTokenService{
		Workspaces: &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme", CasdoorOrg: testOrg}},
		Tokens:     &workspace.MemoryAccessTokenStore{},
		Members:    &workspace.StaticMemberDirectory{Members: []workspace.Member{{Subject: "customer-acme/alice", Name: "alice"}}},
	}
	fake := &fakeWorkspace{}
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	Register(mux, fake.backends(), Options{
		ResourceURL: srv.URL + Path,
		Verifier:    NewTokenVerifier(pats, nil),
		Version:     "test",
	})

	token := sign(jwt.MapClaims{
		"iss": testIssuer, "aud": []string{srv.URL + Path}, "sub": "customer-acme/alice", "owner": testOrg,
		"exp": time.Now().Add(time.Hour).Unix(), "tokenType": "access-token", "scope": "workspace:read",
	})
	if resp := post(t, srv.URL+Path, token, nil); resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("OAuth token with OAuth off: status %d, want 401", resp.StatusCode)
	}
	_, secret, err := pats.CreateAccessToken(t.Context(), "customer-acme/alice", workspace.CreateAccessTokenInput{Name: "a", Scopes: []string{workspace.ScopeWorkspaceRead}})
	if err != nil {
		t.Fatal(err)
	}
	if resp := post(t, srv.URL+Path, secret, nil); resp.StatusCode != http.StatusOK {
		t.Errorf("access token with OAuth off: status %d, want 200", resp.StatusCode)
	}

	resp, err := http.Get(srv.URL + "/.well-known/oauth-protected-resource/mcp")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	var meta map[string]any
	if err := json.Unmarshal(body, &meta); err != nil {
		t.Fatal(err)
	}
	if as, ok := meta["authorization_servers"]; ok && as != nil && len(as.([]any)) > 0 {
		t.Errorf("metadata names authorization servers with OAuth off: %s", body)
	}
}
