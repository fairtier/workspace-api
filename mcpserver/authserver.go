package mcpserver

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/oauthex"

	"github.com/fairtier/workspace-api/workspace"
)

// AuthorizationServerMetadataPath is RFC 8414's well-known location of the
// authorization server's metadata, for an issuer without a path.
const AuthorizationServerMetadataPath = "/.well-known/oauth-authorization-server"

// AuthorizationServerMetadata describes the workspace's Casdoor as /mcp's
// clients need to see it, for serving at the issuer's RFC 8414 location
// (the deployment routes <issuer>/.well-known/oauth-authorization-server
// here; see docs/mcp.md).
//
// Casdoor's own document cannot be used: it advertises client ID metadata
// documents only while anyone may register a client (its dynamic client
// registration), and registration stays off. With this document claude.ai
// identifies itself by its client ID metadata document URL by itself, and
// Casdoor resolves that URL to the application the workspace registered
// under it, without fetching it. Any other metadata document URL is refused
// by Casdoor while registration is off.
//
// So the document says what /mcp's sign-in needs and no more: the
// authorization code grant with PKCE S256 for a public client, refresh,
// client ID metadata documents, the workspace scopes, and no registration
// endpoint. Endpoints are Casdoor's, under the issuer.
func AuthorizationServerMetadata(issuer string) *oauthex.AuthServerMeta {
	base := strings.TrimSuffix(issuer, "/")
	return &oauthex.AuthServerMeta{
		Issuer:                            issuer,
		AuthorizationEndpoint:             base + "/login/oauth/authorize",
		TokenEndpoint:                     base + "/api/login/oauth/access_token",
		JWKSURI:                           base + "/.well-known/jwks",
		ScopesSupported:                   []string{workspace.ScopeWorkspaceRead, workspace.ScopeWorkspaceWrite},
		ResponseTypesSupported:            []string{"code"},
		GrantTypesSupported:               []string{"authorization_code", "refresh_token"},
		TokenEndpointAuthMethodsSupported: []string{"none"},
		CodeChallengeMethodsSupported:     []string{"S256"},
		ClientIDMetadataDocumentSupported: true,
	}
}

// authorizationServerMetadataHandler serves meta like the protected-resource
// metadata: public, any origin, GET only.
func authorizationServerMetadataHandler(meta *oauthex.AuthServerMeta) http.Handler {
	body, err := json.Marshal(meta)
	if err != nil {
		panic(err) // a struct of strings and bools
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		switch r.Method {
		case http.MethodOptions:
			w.WriteHeader(http.StatusNoContent)
		case http.MethodGet, http.MethodHead:
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Cache-Control", "public, max-age=300")
			_, _ = w.Write(body)
		default:
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		}
	})
}
