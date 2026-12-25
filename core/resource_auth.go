package core

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/MicahParks/keyfunc/v3"
	"github.com/golang-jwt/jwt/v5"
)

// casdoorAccessTokenType is the tokenType claim Casdoor puts on an access
// token. Its refresh token carries the same iss, sub and aud (a resource
// indicator retargets both) and differs only here, and its ID token says
// "id-token"; neither may be presented as a bearer. Casdoor 3.x issues an ID
// token identical to the access token, claim for claim, so there it is the
// same credential and passes as one.
const casdoorAccessTokenType = "access-token"

// ResourceTokenAuth verifies OAuth access tokens that the workspace's own
// Casdoor issued for one protected resource: the token was requested with an
// RFC 8707 resource indicator, so its aud is that resource's URL rather than
// the client's ID. This is what an MCP client that signs a person in through
// the authorization server (claude.ai, any OAuth-capable agent) presents.
//
// It is deliberately separate from UserAuth: UserAuth accepts the Console's
// sign-in tokens, whose aud is a client ID, and a resource server must not
// accept a token minted for some other audience (a Console session, another
// app on the same Casdoor). Here the audience IS the check.
//
// A verified token is only "well formed and from our issuer, for us". Whether
// it is still good — not revoked, its person not disabled — is the
// authorization server's to say; callers confirm that separately (token
// introspection), because a JWT stays valid until it expires.
type ResourceTokenAuth struct {
	JWKS keyfunc.Keyfunc
	// Issuer is the canonical issuer, pinned exactly as UserAuth pins it.
	Issuer string
	// Resource is the protected resource's identifier, compared exactly
	// against the aud claim (no normalisation: a trailing slash is another
	// resource).
	Resource string
	// Organization is the Casdoor organization the person must belong to
	// (the owner claim). Any application on the Casdoor can ask for a token
	// for any resource, including one in an organization that is not this
	// workspace's (the built-in one), so the issuer alone does not say the
	// person is a member here. Required.
	Organization string
	// AllowedClients are the OAuth clients (the azp claim) whose tokens are
	// accepted: the clients the workspace registered for this resource on
	// purpose, such as claude.ai's client ID metadata document URL. Required.
	//
	// The audience says the token is for this resource, not who holds it.
	// Any client on the Casdoor may ask for a token for this resource, and a
	// person already signed in to the Casdoor may be sent through a sign-in
	// they never see; were anyone able to register a client there (dynamic
	// client registration), its code would go to an address of their
	// choosing. Only a client whose redirect addresses the workspace chose
	// is trusted to deliver the code to the person's own agent.
	AllowedClients []string
}

// ResourceIdentity is a verified resource token's caller.
type ResourceIdentity struct {
	Identity
	// Scopes are the scope claim's values, as the client asked for them.
	Scopes []string
	// ClientID is the azp claim: the OAuth client the person signed in to
	// (a client ID metadata document URL, or a registered client's ID).
	ClientID string
}

// configured reports whether every check has what it needs: a missing
// value fails closed rather than skipping its check.
func (a ResourceTokenAuth) configured() bool {
	return a.Resource != "" && a.Organization != "" && a.Issuer != "" && len(a.AllowedClients) > 0
}

// Authenticate verifies a bare bearer token issued for a.Resource.
func (a ResourceTokenAuth) Authenticate(ctx context.Context, token string) (ResourceIdentity, error) {
	if !a.configured() {
		return ResourceIdentity{}, errors.New("resource token verification is not configured")
	}
	parsed, err := jwt.Parse(token, a.JWKS.KeyfuncCtx(ctx),
		jwt.WithValidMethods(validSigningMethods),
		jwt.WithExpirationRequired(),
		jwt.WithIssuer(a.Issuer),
		jwt.WithAudience(a.Resource),
	)
	if err != nil {
		return ResourceIdentity{}, errors.New("invalid token")
	}
	claims, ok := parsed.Claims.(jwt.MapClaims)
	if !ok {
		return ResourceIdentity{}, errors.New("invalid token")
	}
	// Organization is required above, so the shared check always pins it.
	sub, err := checkCasdoorUserClaims(claims, a.Organization)
	if err != nil {
		return ResourceIdentity{}, err
	}
	exp, err := claims.GetExpirationTime()
	if err != nil || exp == nil {
		return ResourceIdentity{}, errors.New("invalid token")
	}
	clientID := stringClaim(claims, "azp")
	if !slices.Contains(a.AllowedClients, clientID) {
		return ResourceIdentity{}, errors.New("token was issued to a client this workspace does not accept")
	}
	scopes, err := splitScope(stringClaim(claims, "scope"))
	if err != nil {
		return ResourceIdentity{}, err
	}
	return ResourceIdentity{
		Identity: Identity{
			UserID:    UserID(sub),
			Profile:   tokenProfile(sub, claims),
			ExpiresAt: exp.Time,
		},
		Scopes:   scopes,
		ClientID: clientID,
	}, nil
}

// checkCasdoorUserClaims applies the Casdoor-specific checks the JWT parser
// cannot, shared by every verifier of a person's token: an access token (not
// the refresh or ID token), of a person (not an application), of the given
// organization (skipped when org is empty), and not sender-constrained. It
// returns the subject.
func checkCasdoorUserClaims(claims jwt.MapClaims, org string) (string, error) {
	if stringClaim(claims, "tokenType") != casdoorAccessTokenType {
		return "", errors.New("not an access token")
	}
	sub, err := claims.GetSubject()
	if err != nil || sub == "" {
		return "", errors.New("missing subject")
	}
	if UserID(sub).IsServiceAccount() {
		return "", errors.New("service-account token is not a user identity")
	}
	// Only a token row may yield an access token's principal.
	if UserID(sub).IsTokenPrincipal() {
		return "", errors.New("invalid subject")
	}
	if org != "" && stringClaim(claims, "owner") != org {
		return "", errors.New("token is not for a member of this workspace's organization")
	}
	// A sender-constrained token (DPoP, RFC 9449) is bound to a key this
	// server does not check; accepting it as a plain bearer would drop the
	// binding the client asked for.
	if _, bound := claims["cnf"]; bound {
		return "", errors.New("sender-constrained tokens are not supported")
	}
	return sub, nil
}

// splitScope splits a scope claim on single spaces (RFC 6749 §3.3), and
// refuses one that another reader could split differently.
//
// The scope claim is what the client asked for, verbatim: Casdoor checks a
// client's custom scopes, and asks the person to consent to them, on its
// own reading of the request, which splits on spaces only. A claim this
// server read with other separators would hold scopes Casdoor never asked
// about: "workspace:read,workspace:write" is no custom scope to Casdoor, so
// it issues a code without consent, and a comma-splitting reader would then
// grant write. So a comma, a plus (a space in form encoding), any other
// whitespace, an empty entry (two spaces, a leading or trailing one) or a
// character outside RFC 6749's scope-token set makes the whole token
// invalid rather than a different list of scopes.
func splitScope(s string) ([]string, error) {
	if s == "" {
		return nil, nil
	}
	scopes := strings.Split(s, " ")
	for _, scope := range scopes {
		if scope == "" {
			return nil, errors.New("invalid scope claim: empty entry")
		}
		if i := strings.IndexFunc(scope, notScopeChar); i >= 0 {
			return nil, fmt.Errorf("invalid scope claim: %q in %q", scope[i:], scope)
		}
	}
	return scopes, nil
}

// notScopeChar reports a character outside RFC 6749's scope-token set
// (%x21 / %x23-5B / %x5D-7E), or a comma or plus, which another reader
// takes for a separator.
func notScopeChar(r rune) bool {
	return r < 0x21 || r > 0x7e || strings.ContainsRune(`"\,+`, r)
}
