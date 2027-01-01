package workspace

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/fairtier/workspace-api/core"
)

// Workspace access tokens (PATs): long-lived, revocable bearer credentials a
// person mints for a non-interactive client of their own. A token acts as the
// person who minted it, within its scopes, and its scopes also decide where it
// is accepted:
//
//   - workspace:read and workspace:write are for an agent, and only /mcp
//     accepts them;
//   - workspace:manage is for a machine (a script, CI, an IaC run), and only
//     the ConnectRPC API accepts it — never /mcp, and never the RPCs that
//     manage tokens, users or roles, or that hand the workspace's data or
//     identity to somewhere else (server.accessTokenRPCs lists them);
//   - workspace:inspect is manage's read-only half (a plan on a pull
//     request, a refresh, an import, a monitor): the ConnectRPC API only,
//     and only the reads of that allowlist plus the catalog's table list
//     and table descriptions. No write, no trigger and no SQL.
//
// Either way no token can mint, revoke or grant: that takes a person's
// interactive sign-in.

// Access token scopes. Write implies read: a token that may trigger a
// pipeline but not look at it would be useless to the agent holding it.
// Manage and inspect each stand alone: a token carries one of them or the
// agent scopes, never two of the three, so that the one credential is never
// valid on both surfaces, and an API token is checked against one scope's
// list only. Manage does not imply inspect: each API scope is checked for
// what it is.
const (
	ScopeWorkspaceRead    = "workspace:read"
	ScopeWorkspaceWrite   = "workspace:write"
	ScopeWorkspaceManage  = "workspace:manage"
	ScopeWorkspaceInspect = "workspace:inspect"
)

// scopeChoices is what an unknown or missing scope's error offers.
const scopeChoices = "workspace:read, workspace:write, workspace:manage or workspace:inspect"

// AccessTokenPrefix marks a workspace access token's plaintext. It makes a
// leaked token recognizable to secret scanners, and lets a verifier route a
// bearer value without trying to parse it as a JWT first.
const AccessTokenPrefix = "ftw_"

const (
	accessTokenSecretBytes = 32
	// displayPrefixLen is how much of the plaintext the list view shows:
	// "ftw_" plus 8 hex characters (32 bits) — enough to tell tokens apart,
	// nowhere near enough to guess the rest.
	displayPrefixLen = len(AccessTokenPrefix) + 8

	DefaultAccessTokenLifetime = 90 * 24 * time.Hour
	MaxAccessTokenLifetime     = 365 * 24 * time.Hour
	maxAccessTokenNameLen      = 100

	// lastUsedThrottle bounds how often a token's last_used_at is written:
	// an agent can make dozens of calls a minute, and the column only has
	// to answer "is this token still in use".
	lastUsedThrottle = time.Minute
)

var (
	// ErrAccessTokenNotFound means no token with that id belongs to the caller.
	ErrAccessTokenNotFound = errors.New("access token not found")
	// ErrInvalidAccessToken is the single answer to every failed bearer
	// verification — unknown, malformed, revoked, expired or foreign — so a
	// caller probing tokens learns nothing about which it hit.
	ErrInvalidAccessToken = errors.New("invalid access token")
	// ErrNotWorkspaceAdmin refuses the workspace-wide token RPCs to a member
	// who is not an administrator of the workspace.
	ErrNotWorkspaceAdmin = errors.New("only a workspace administrator can manage other people's access tokens")
)

// RevokeReason says why a token was revoked.
type RevokeReason string

const (
	// RevokedByOwner: the person who minted it revoked it. Also what a
	// revocation recorded before reasons were (migration 000012) reads as:
	// until then only the owner could revoke.
	RevokedByOwner RevokeReason = "owner"
	// RevokedByAdmin: a workspace administrator revoked it.
	RevokedByAdmin RevokeReason = "admin"
	// RevokedOwnerRemoved: its owner is no longer an active member of the
	// workspace (removed, disabled or deleted in the workspace's Casdoor).
	// Recorded when the workspace notices — at the token's next use or the
	// next administrator listing — but the token stops working the moment
	// the directory says so, recorded or not.
	RevokedOwnerRemoved RevokeReason = "owner_removed"
)

// TokenOwnerKind says who a token belongs to.
type TokenOwnerKind string

const (
	// TokenOwnedByPerson: the person who minted it (UserSub). It acts as
	// them and works only while they are an active member. The zero value
	// reads as this, which is what every token minted before owner kinds
	// existed (migration 000016) is.
	TokenOwnedByPerson TokenOwnerKind = "person"
	// TokenOwnedByWorkspace: the workspace itself, for a CI job or an IaC
	// run that must outlive whoever set it up. A workspace administrator
	// mints it (UserSub records who), only administrators list and revoke
	// it, and it acts as its own principal (AccessToken.Principal), never
	// as a person, so removing its creator neither ends it nor leaves it
	// acting as someone who is gone.
	TokenOwnedByWorkspace TokenOwnerKind = "workspace"
)

// IsTokenPrincipal reports whether id is the principal of a workspace-owned
// access token rather than a person (core.UserID.IsTokenPrincipal). Every
// sign-in verifier refuses such a subject (core's Casdoor claim checks), so
// it only ever comes from a token row.
func IsTokenPrincipal(id core.UserID) bool { return id.IsTokenPrincipal() }

// AccessToken is a stored token's metadata. The secret itself is never held
// here: only its SHA-256, which the store indexes.
type AccessToken struct {
	ID           string
	CustomerSlug string
	// UserSub is the person who minted the token: its owner when OwnerKind
	// is TokenOwnedByPerson, only its creator when the workspace owns it.
	UserSub    core.UserID
	OwnerKind  TokenOwnerKind
	Name       string
	Prefix     string
	Hash       []byte
	Scopes     []string
	CreatedAt  time.Time
	ExpiresAt  time.Time
	LastUsedAt *time.Time
	RevokedAt  *time.Time
	// RevokedReason is set together with RevokedAt.
	RevokedReason RevokeReason
}

// WorkspaceOwned reports whether the workspace, not a person, owns the token.
func (t *AccessToken) WorkspaceOwned() bool { return t.OwnerKind == TokenOwnedByWorkspace }

// Principal is who a call made with the token acts as: its owner for a
// person's token, the token's own principal for a workspace's.
func (t *AccessToken) Principal() core.UserID {
	if t.WorkspaceOwned() {
		return core.TokenPrincipal(t.ID)
	}
	return t.UserSub
}

// HasScope reports whether the token grants scope, write implying read.
func (t *AccessToken) HasScope(scope string) bool {
	return HasAccessScope(t.Scopes, scope)
}

// HasAccessScope reports whether scopes grants scope, write implying read.
func HasAccessScope(scopes []string, scope string) bool {
	if slices.Contains(scopes, scope) {
		return true
	}
	return scope == ScopeWorkspaceRead && slices.Contains(scopes, ScopeWorkspaceWrite)
}

// AccessTokenStore persists access tokens.
type AccessTokenStore interface {
	// CreateAccessToken inserts t, setting ID and CreatedAt.
	CreateAccessToken(ctx context.Context, t *AccessToken) error
	// ListAccessTokens returns the tokens one person owns, newest first:
	// never the workspace-owned tokens they created.
	ListAccessTokens(ctx context.Context, customerSlug string, userSub core.UserID) ([]AccessToken, error)
	// GetAccessTokenByHash returns the token with that secret hash, or
	// ErrAccessTokenNotFound. It does not filter on revocation or expiry;
	// the service decides.
	GetAccessTokenByHash(ctx context.Context, hash []byte) (*AccessToken, error)
	// ListWorkspaceAccessTokens returns every token of the workspace,
	// whoever owns it, newest first.
	ListWorkspaceAccessTokens(ctx context.Context, customerSlug string) ([]AccessToken, error)
	// RevokeAccessToken sets revoked_at and the reason on one of the tokens
	// the person owns (a no-op when already revoked: the first revocation's
	// time and reason stay), or returns ErrAccessTokenNotFound — also for a
	// workspace-owned token they created.
	RevokeAccessToken(ctx context.Context, customerSlug string, userSub core.UserID, id string, at time.Time) error
	// RevokeWorkspaceAccessToken revokes any token of the workspace, with
	// the same first-revocation-wins rule, or returns ErrAccessTokenNotFound.
	RevokeWorkspaceAccessToken(ctx context.Context, customerSlug, id string, at time.Time, reason RevokeReason) error
	// RevokeOwnerAccessTokens revokes every not-yet-revoked token one person
	// owns in the workspace and reports how many it revoked. Workspace-owned
	// tokens they created are not theirs and stay.
	RevokeOwnerAccessTokens(ctx context.Context, customerSlug string, userSub core.UserID, at time.Time, reason RevokeReason) (int, error)
	// TouchAccessToken records a use.
	TouchAccessToken(ctx context.Context, id string, at time.Time) error
}

// AccessTokenService mints, lists, revokes and verifies access tokens.
type AccessTokenService struct {
	Workspaces Resolver
	Tokens     AccessTokenStore
	// Members is the workspace's own member list. Required: a token is
	// refused unless its owner is an active member at the moment of use;
	// with no directory every token is refused (as unavailable, revoking
	// nothing).
	Members MemberDirectory
	Logger  *slog.Logger
	// Now and Random are seams for tests; nil uses time.Now and crypto/rand.
	Now    func() time.Time
	Random func([]byte) error

	mu       sync.Mutex
	lastSeen map[string]time.Time // token id -> last recorded use
}

// CreateAccessTokenInput is what a person asks for when minting a token.
type CreateAccessTokenInput struct {
	Name   string
	Scopes []string
	// Lifetime is the requested validity; zero means the default.
	Lifetime time.Duration
}

// CreateAccessToken mints a token for the caller and returns it with its
// plaintext secret. The secret is never stored or logged; this is the only
// place it exists.
func (s *AccessTokenService) CreateAccessToken(ctx context.Context, callerID core.UserID, in CreateAccessTokenInput) (*AccessToken, string, error) {
	name, scopes, lifetime, err := validateAccessTokenInput(in)
	if err != nil {
		return nil, "", err
	}
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, "", err
	}
	// A sign-in token outlives its person's removal by up to its own expiry;
	// it must not be able to turn that into a token that lives 365 days.
	if _, err := s.member(ctx, callerID); err != nil {
		return nil, "", err
	}
	return s.mint(ctx, ws.Slug, callerID, TokenOwnedByPerson, name, scopes, lifetime)
}

// CreateWorkspaceAccessToken mints a token the workspace owns, for a
// workspace administrator: one that keeps working after its creator leaves,
// for a CI job or an IaC run. Anyone else gets ErrNotWorkspaceAdmin.
func (s *AccessTokenService) CreateWorkspaceAccessToken(ctx context.Context, callerID core.UserID, in CreateAccessTokenInput) (*AccessToken, string, error) {
	name, scopes, lifetime, err := validateAccessTokenInput(in)
	if err != nil {
		return nil, "", err
	}
	// requireAdmin asks the directory, so a sign-in that outlives its
	// person's removal or demotion cannot mint one either.
	ws, err := s.requireAdmin(ctx, callerID)
	if err != nil {
		return nil, "", err
	}
	t, secret, err := s.mint(ctx, ws.Slug, callerID, TokenOwnedByWorkspace, name, scopes, lifetime)
	if err == nil && s.Logger != nil {
		s.Logger.Info("workspace access token created", "token_id", t.ID, "admin", string(callerID), "scopes", t.Scopes)
	}
	return t, secret, err
}

func (s *AccessTokenService) mint(ctx context.Context, slug string, creator core.UserID, kind TokenOwnerKind, name string, scopes []string, lifetime time.Duration) (*AccessToken, string, error) {
	secret, err := s.newSecret()
	if err != nil {
		return nil, "", fmt.Errorf("generate access token: %w", err)
	}
	t := &AccessToken{
		CustomerSlug: slug,
		UserSub:      creator,
		OwnerKind:    kind,
		Name:         name,
		Prefix:       secret[:displayPrefixLen],
		Hash:         HashAccessToken(secret),
		Scopes:       scopes,
		ExpiresAt:    s.now().Add(lifetime).UTC(),
	}
	if err := s.Tokens.CreateAccessToken(ctx, t); err != nil {
		return nil, "", err
	}
	return t, secret, nil
}

// ListAccessTokens returns the caller's own tokens.
func (s *AccessTokenService) ListAccessTokens(ctx context.Context, callerID core.UserID) ([]AccessToken, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, err
	}
	return s.Tokens.ListAccessTokens(ctx, ws.Slug, callerID)
}

// RevokeAccessToken revokes one of the caller's own tokens.
func (s *AccessTokenService) RevokeAccessToken(ctx context.Context, callerID core.UserID, id string) error {
	if id == "" {
		return &ErrInvalidSourceConfig{Field: "id", Msg: "id is required"}
	}
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return err
	}
	return s.Tokens.RevokeAccessToken(ctx, ws.Slug, callerID, id, s.now().UTC())
}

// IsWorkspaceAdmin reports whether the caller administers the workspace's
// access tokens: an active member whom the workspace's own directory marks
// as an administrator. A directory outage is an error, not a "no".
func (s *AccessTokenService) IsWorkspaceAdmin(ctx context.Context, callerID core.UserID) (bool, error) {
	if _, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID); err != nil {
		return false, err
	}
	role, _, err := LookupRole(ctx, s.Members, s.Logger, callerID)
	return role == RoleAdmin, err
}

// WorkspaceAccessToken is a token as an administrator sees it: with the person
// who minted it (its owner, or for a workspace-owned token its creator).
// Owner is nil when that person is no longer a member.
type WorkspaceAccessToken struct {
	AccessToken
	Owner *Member
}

// ListWorkspaceAccessTokens returns every token of the workspace with the
// person who minted it, for an administrator. A person's tokens whose owner is
// no longer a member are revoked on the way (RevokedOwnerRemoved), so the list
// shows why they no longer work; a workspace-owned token whose creator left
// is not.
func (s *AccessTokenService) ListWorkspaceAccessTokens(ctx context.Context, callerID core.UserID) ([]WorkspaceAccessToken, error) {
	ws, err := s.requireAdmin(ctx, callerID)
	if err != nil {
		return nil, err
	}
	tokens, err := s.Tokens.ListWorkspaceAccessTokens(ctx, ws.Slug)
	if err != nil {
		return nil, err
	}
	owners, removed, err := s.tokenOwners(ctx, tokens)
	if err != nil {
		return nil, err
	}
	now := s.now().UTC()
	out := make([]WorkspaceAccessToken, 0, len(tokens))
	marked := map[core.UserID]bool{}
	for _, t := range tokens {
		if removed[t.UserSub] && t.RevokedAt == nil && !t.WorkspaceOwned() {
			if !marked[t.UserSub] {
				s.revokeRemovedOwner(ctx, ws.Slug, t.UserSub)
				marked[t.UserSub] = true
			}
			t.RevokedAt, t.RevokedReason = &now, RevokedOwnerRemoved
		}
		out = append(out, WorkspaceAccessToken{AccessToken: t, Owner: owners[t.UserSub]})
	}
	return out, nil
}

// tokenOwners looks up each distinct owner once: the members among them, and
// those the directory says are gone. A directory outage fails the whole
// lookup, so nobody is taken for removed because Casdoor was down.
func (s *AccessTokenService) tokenOwners(ctx context.Context, tokens []AccessToken) (map[core.UserID]*Member, map[core.UserID]bool, error) {
	owners := map[core.UserID]*Member{}
	removed := map[core.UserID]bool{}
	for _, t := range tokens {
		if _, seen := owners[t.UserSub]; seen || removed[t.UserSub] {
			continue
		}
		m, err := s.member(ctx, t.UserSub)
		switch {
		case errors.Is(err, ErrNotMember):
			removed[t.UserSub] = true
		case err != nil:
			return nil, nil, err
		default:
			owners[t.UserSub] = m
		}
	}
	return owners, removed, nil
}

// RevokeWorkspaceAccessToken revokes any token of the workspace, for an
// administrator.
func (s *AccessTokenService) RevokeWorkspaceAccessToken(ctx context.Context, callerID core.UserID, id string) error {
	if id == "" {
		return &ErrInvalidSourceConfig{Field: "id", Msg: "id is required"}
	}
	ws, err := s.requireAdmin(ctx, callerID)
	if err != nil {
		return err
	}
	if err := s.Tokens.RevokeWorkspaceAccessToken(ctx, ws.Slug, id, s.now().UTC(), RevokedByAdmin); err != nil {
		return err
	}
	if s.Logger != nil {
		s.Logger.Info("access token revoked by an administrator", "token_id", id, "admin", string(callerID))
	}
	return nil
}

func (s *AccessTokenService) requireAdmin(ctx context.Context, callerID core.UserID) (*Workspace, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, err
	}
	if err := requireAdminRole(ctx, s.Members, s.Logger, callerID, ErrNotWorkspaceAdmin); err != nil {
		return nil, err
	}
	return ws, nil
}

// member asks the directory, refusing everyone when there is none.
func (s *AccessTokenService) member(ctx context.Context, subject core.UserID) (*Member, error) {
	// No directory means nobody can be checked, not that everybody left:
	// refusing as unavailable revokes nothing.
	if s.Members == nil {
		return nil, fmt.Errorf("%w: no member directory is configured", ErrMembersUnavailable)
	}
	m, err := s.Members.GetMember(ctx, subject)
	if err != nil && !errors.Is(err, ErrNotMember) {
		// The cause (Casdoor's answer, its address) is for the log, not the
		// caller.
		if s.Logger != nil {
			s.Logger.Error("ask the workspace's member list", "err", err)
		}
		return nil, ErrMembersUnavailable
	}
	return m, err
}

// revokeRemovedOwner records that a removed owner's tokens are revoked. Best
// effort: the tokens are refused whether or not this write lands, because
// every use asks the directory again.
func (s *AccessTokenService) revokeRemovedOwner(ctx context.Context, slug string, owner core.UserID) {
	n, err := s.Tokens.RevokeOwnerAccessTokens(ctx, slug, owner, s.now().UTC(), RevokedOwnerRemoved)
	if s.Logger == nil {
		return
	}
	if err != nil {
		s.Logger.Warn("record revocation of a removed member's access tokens", "owner", string(owner), "err", err)
		return
	}
	if n > 0 {
		s.Logger.Info("revoked the access tokens of a person no longer in the workspace", "owner", string(owner), "tokens", n)
	}
}

// AuthenticateAccessToken verifies a plaintext bearer secret and returns the
// token it names. Every failure is ErrInvalidAccessToken except a store
// outage, which is returned as is so it surfaces as a server error rather
// than as a credential the caller should throw away.
//
// The token must still belong to the workspace this deployment serves for its
// owner: the customer_slug column is the tenant boundary on every other row,
// and a token is no exception.
func (s *AccessTokenService) AuthenticateAccessToken(ctx context.Context, secret string) (*AccessToken, error) {
	if !looksLikeAccessToken(secret) {
		return nil, ErrInvalidAccessToken
	}
	t, err := s.Tokens.GetAccessTokenByHash(ctx, HashAccessToken(secret))
	if errors.Is(err, ErrAccessTokenNotFound) {
		return nil, ErrInvalidAccessToken
	}
	if err != nil {
		return nil, err
	}
	if err := s.checkUsable(ctx, t); err != nil {
		return nil, err
	}
	s.recordUse(t.ID)
	return t, nil
}

func (s *AccessTokenService) checkUsable(ctx context.Context, t *AccessToken) error {
	if t.RevokedAt != nil || !s.now().Before(t.ExpiresAt) {
		return ErrInvalidAccessToken
	}
	switch t.OwnerKind {
	case TokenOwnedByWorkspace:
		return s.checkWorkspaceOwned(ctx, t)
	case TokenOwnedByPerson, "":
	default:
		return ErrInvalidAccessToken // a kind this binary does not know
	}
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, t.UserSub)
	if err != nil || ws.Slug != t.CustomerSlug {
		return ErrInvalidAccessToken
	}
	// The row says who minted the token, not whether they are still here:
	// ask the workspace's own directory, every time (it may cache briefly).
	_, err = s.member(ctx, t.UserSub)
	if errors.Is(err, ErrNotMember) {
		s.revokeRemovedOwner(ctx, t.CustomerSlug, t.UserSub)
		return ErrInvalidAccessToken
	}
	if err != nil {
		return fmt.Errorf("check access token owner: %w", err)
	}
	return nil
}

// checkWorkspaceOwned: nobody to ask about, since the workspace owns the
// token and only expiry or an administrator's revocation ends it. Its row must
// still be this deployment's workspace, decided as for a person's token: by
// what the resolver answers for the caller the token acts as. A resolver that
// does not know the principal (a multi-tenant one) refuses it.
func (s *AccessTokenService) checkWorkspaceOwned(ctx context.Context, t *AccessToken) error {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, t.Principal())
	if err != nil || ws.Slug != t.CustomerSlug {
		return ErrInvalidAccessToken
	}
	return nil
}

// recordUse writes last_used_at at most once per lastUsedThrottle per token,
// off the request path: a slow or failing write must never fail or slow the
// call it is bookkeeping for.
func (s *AccessTokenService) recordUse(id string) {
	now := s.now()
	s.mu.Lock()
	if s.lastSeen == nil {
		s.lastSeen = map[string]time.Time{}
	}
	if last, ok := s.lastSeen[id]; ok && now.Sub(last) < lastUsedThrottle {
		s.mu.Unlock()
		return
	}
	s.lastSeen[id] = now
	s.mu.Unlock()

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.Tokens.TouchAccessToken(ctx, id, now.UTC()); err != nil && s.Logger != nil {
			s.Logger.Warn("record access token use", "token_id", id, "err", err)
		}
	}()
}

func (s *AccessTokenService) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func (s *AccessTokenService) newSecret() (string, error) {
	buf := make([]byte, accessTokenSecretBytes)
	read := s.Random
	if read == nil {
		read = func(b []byte) error {
			_, err := rand.Read(b)
			return err
		}
	}
	if err := read(buf); err != nil {
		return "", err
	}
	return AccessTokenPrefix + hex.EncodeToString(buf), nil
}

// HashAccessToken is the stored form of a secret.
func HashAccessToken(secret string) []byte {
	sum := sha256.Sum256([]byte(secret))
	return sum[:]
}

// LooksLikeAccessToken reports whether a bearer value has the access token
// shape. It routes a bearer value; it authenticates nothing.
func LooksLikeAccessToken(bearer string) bool {
	return strings.HasPrefix(bearer, AccessTokenPrefix)
}

func looksLikeAccessToken(secret string) bool {
	body, ok := strings.CutPrefix(secret, AccessTokenPrefix)
	if !ok || len(body) != 2*accessTokenSecretBytes {
		return false
	}
	_, err := hex.DecodeString(body)
	return err == nil
}

// validateAccessTokenInput normalizes a create request: trimmed name, a
// deduplicated scope set in canonical order, and a bounded lifetime.
func validateAccessTokenInput(in CreateAccessTokenInput) (string, []string, time.Duration, error) {
	name := strings.TrimSpace(in.Name)
	if name == "" {
		return "", nil, 0, &ErrInvalidSourceConfig{Field: "name", Msg: "name is required"}
	}
	if len(name) > maxAccessTokenNameLen {
		return "", nil, 0, &ErrInvalidSourceConfig{Field: "name", Msg: fmt.Sprintf("name must be at most %d characters", maxAccessTokenNameLen)}
	}
	scopes, err := normalizeScopes(in.Scopes)
	if err != nil {
		return "", nil, 0, err
	}
	lifetime := in.Lifetime
	switch {
	case lifetime == 0:
		lifetime = DefaultAccessTokenLifetime
	case lifetime < 0 || lifetime > MaxAccessTokenLifetime:
		return "", nil, 0, &ErrInvalidSourceConfig{Field: "expires_in_days", Msg: "expiry must be between 1 and 365 days"}
	}
	return name, scopes, lifetime, nil
}

func normalizeScopes(in []string) ([]string, error) {
	if len(in) == 0 {
		return nil, &ErrInvalidSourceConfig{Field: "scopes", Msg: "at least one scope is required (" + scopeChoices + ")"}
	}
	has := map[string]bool{}
	for _, s := range in {
		switch s {
		case ScopeWorkspaceRead, ScopeWorkspaceWrite, ScopeWorkspaceManage, ScopeWorkspaceInspect:
			has[s] = true
		default:
			return nil, &ErrInvalidSourceConfig{Field: "scopes", Msg: fmt.Sprintf("unknown scope %q (want %s)", s, scopeChoices)}
		}
	}
	return canonicalScopes(has)
}

// canonicalScopes is a set of known scopes as a token stores it, or why the
// set is not one a token may carry.
func canonicalScopes(has map[string]bool) ([]string, error) {
	manage, inspect := has[ScopeWorkspaceManage], has[ScopeWorkspaceInspect]
	agent := has[ScopeWorkspaceRead] || has[ScopeWorkspaceWrite]
	switch {
	case manage && inspect:
		return nil, &ErrInvalidSourceConfig{Field: "scopes", Msg: "workspace:manage and workspace:inspect cannot be combined: a token for the API is either read-only or not"}
	case (manage || inspect) && agent:
		return nil, &ErrInvalidSourceConfig{Field: "scopes", Msg: "workspace:manage and workspace:inspect cannot be combined with workspace:read or workspace:write: a token is either for the API or for /mcp"}
	case manage:
		return []string{ScopeWorkspaceManage}, nil
	case inspect:
		return []string{ScopeWorkspaceInspect}, nil
	case has[ScopeWorkspaceWrite]:
		// Write implies read, and storing the implication explicitly keeps
		// every reader of the column honest without knowing the rule.
		return []string{ScopeWorkspaceRead, ScopeWorkspaceWrite}, nil
	}
	return []string{ScopeWorkspaceRead}, nil
}
