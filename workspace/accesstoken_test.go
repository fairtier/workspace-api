package workspace

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
)

const (
	patAlice core.UserID = "customer-acme/alice"
	patBob   core.UserID = "customer-acme/bob"
)

type patClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *patClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *patClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

const patAdmin core.UserID = "customer-acme/admin"

func newPATService(t *testing.T) (*AccessTokenService, *MemoryAccessTokenStore, *patClock) {
	t.Helper()
	svc, store, clock, _ := newPATServiceWithMembers(t)
	return svc, store, clock
}

// newPATServiceWithMembers is newPATService with its member directory:
// alice and bob are members, admin is the workspace's administrator.
func newPATServiceWithMembers(t *testing.T) (*AccessTokenService, *MemoryAccessTokenStore, *patClock, *StaticMemberDirectory) {
	t.Helper()
	store := &MemoryAccessTokenStore{}
	clock := &patClock{now: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	members := &StaticMemberDirectory{Members: []Member{
		{Subject: patAlice, Name: "alice", DisplayName: "Alice"},
		{Subject: patBob, Name: "bob", Email: "bob@example.com"},
		{Subject: patAdmin, Name: "admin", Admin: true},
	}}
	svc := &AccessTokenService{
		Workspaces: &StaticResolver{Workspace: Workspace{Slug: "acme", CasdoorOrg: "customer-acme"}},
		Tokens:     store,
		Members:    members,
		Now:        clock.Now,
	}
	return svc, store, clock, members
}

func mustCreatePAT(t *testing.T, svc *AccessTokenService, user core.UserID, scopes ...string) (*AccessToken, string) {
	t.Helper()
	tok, secret, err := svc.CreateAccessToken(context.Background(), user, CreateAccessTokenInput{Name: "laptop", Scopes: scopes})
	if err != nil {
		t.Fatalf("CreateAccessToken: %v", err)
	}
	return tok, secret
}

func TestCreateAccessToken_StoresOnlyTheHash(t *testing.T) {
	svc, store, clock := newPATService(t)
	tok, secret := mustCreatePAT(t, svc, patAlice, ScopeWorkspaceRead)

	if !strings.HasPrefix(secret, "ftw_") || len(secret) != len("ftw_")+64 {
		t.Fatalf("secret %q: want ftw_ + 64 hex chars", secret)
	}
	sum := sha256.Sum256([]byte(secret))
	if !bytes.Equal(tok.Hash, sum[:]) {
		t.Error("stored hash is not the SHA-256 of the secret")
	}
	if tok.Prefix != secret[:12] {
		t.Errorf("prefix = %q, want %q", tok.Prefix, secret[:12])
	}
	if tok.CustomerSlug != "acme" || tok.UserSub != patAlice {
		t.Errorf("owner = %s/%s, want acme/%s", tok.CustomerSlug, tok.UserSub, patAlice)
	}
	if want := clock.Now().Add(90 * 24 * time.Hour); !tok.ExpiresAt.Equal(want) {
		t.Errorf("expires_at = %v, want the 90-day default %v", tok.ExpiresAt, want)
	}
	stored, err := store.GetAccessTokenByHash(context.Background(), sum[:])
	if err != nil {
		t.Fatalf("lookup by hash: %v", err)
	}
	// Nothing in the stored row may carry the plaintext.
	if strings.Contains(stored.Name+stored.Prefix+string(stored.Hash), secret) {
		t.Error("the plaintext secret was stored")
	}

	_, second := mustCreatePAT(t, svc, patAlice, ScopeWorkspaceRead)
	if second == secret {
		t.Error("two tokens share a secret")
	}
}

func TestCreateAccessToken_Validation(t *testing.T) {
	svc, _, _ := newPATService(t)
	tests := []struct {
		name string
		in   CreateAccessTokenInput
	}{
		{"no name", CreateAccessTokenInput{Scopes: []string{ScopeWorkspaceRead}}},
		{"blank name", CreateAccessTokenInput{Name: "   ", Scopes: []string{ScopeWorkspaceRead}}},
		{"long name", CreateAccessTokenInput{Name: strings.Repeat("x", 101), Scopes: []string{ScopeWorkspaceRead}}},
		{"no scopes", CreateAccessTokenInput{Name: "n"}},
		{"manage with read", CreateAccessTokenInput{Name: "n", Scopes: []string{ScopeWorkspaceManage, ScopeWorkspaceRead}}},
		{"manage with write", CreateAccessTokenInput{Name: "n", Scopes: []string{ScopeWorkspaceWrite, ScopeWorkspaceManage}}},
		{"unknown scope", CreateAccessTokenInput{Name: "n", Scopes: []string{"admin"}}},
		{"over a year", CreateAccessTokenInput{Name: "n", Scopes: []string{ScopeWorkspaceRead}, Lifetime: 366 * 24 * time.Hour}},
		{"negative", CreateAccessTokenInput{Name: "n", Scopes: []string{ScopeWorkspaceRead}, Lifetime: -time.Hour}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := svc.CreateAccessToken(context.Background(), patAlice, tc.in)
			var invalid *ErrInvalidSourceConfig
			if !errors.As(err, &invalid) {
				t.Fatalf("err = %v, want a validation error", err)
			}
		})
	}
}

func TestCreateAccessToken_ScopesAndLifetime(t *testing.T) {
	svc, _, clock := newPATService(t)
	tok, _, err := svc.CreateAccessToken(context.Background(), patAlice, CreateAccessTokenInput{
		Name: "ci", Scopes: []string{ScopeWorkspaceWrite, ScopeWorkspaceWrite}, Lifetime: 365 * 24 * time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{ScopeWorkspaceRead, ScopeWorkspaceWrite}; !slices.Equal(tok.Scopes, want) {
		t.Errorf("scopes = %v, want write to imply read: %v", tok.Scopes, want)
	}
	if want := clock.Now().Add(365 * 24 * time.Hour); !tok.ExpiresAt.Equal(want) {
		t.Errorf("expires_at = %v, want %v", tok.ExpiresAt, want)
	}
}

// A manage token carries manage alone, and manage implies neither agent
// scope: the one credential is never good on both /mcp and the API.
func TestCreateAccessToken_ManageStandsAlone(t *testing.T) {
	svc, _, _ := newPATService(t)
	tok, _, err := svc.CreateAccessToken(context.Background(), patAlice, CreateAccessTokenInput{
		Name: "terraform", Scopes: []string{ScopeWorkspaceManage, ScopeWorkspaceManage},
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{ScopeWorkspaceManage}; !slices.Equal(tok.Scopes, want) {
		t.Errorf("scopes = %v, want %v", tok.Scopes, want)
	}
	if tok.HasScope(ScopeWorkspaceRead) || tok.HasScope(ScopeWorkspaceWrite) || !tok.HasScope(ScopeWorkspaceManage) {
		t.Errorf("manage token scopes read as read=%v write=%v manage=%v",
			tok.HasScope(ScopeWorkspaceRead), tok.HasScope(ScopeWorkspaceWrite), tok.HasScope(ScopeWorkspaceManage))
	}
	write, _, err := svc.CreateAccessToken(context.Background(), patAlice, CreateAccessTokenInput{Name: "agent", Scopes: []string{ScopeWorkspaceWrite}})
	if err != nil {
		t.Fatal(err)
	}
	if write.HasScope(ScopeWorkspaceManage) {
		t.Error("a write token reads as manage")
	}
}

// An inspect token carries inspect alone: it is not manage, not an agent's
// scope, and combines with neither.
func TestCreateAccessToken_InspectStandsAlone(t *testing.T) {
	svc, _, _ := newPATService(t)
	ctx := context.Background()
	tok, _, err := svc.CreateAccessToken(ctx, patAlice, CreateAccessTokenInput{
		Name: "terraform plan", Scopes: []string{ScopeWorkspaceInspect, ScopeWorkspaceInspect},
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{ScopeWorkspaceInspect}; !slices.Equal(tok.Scopes, want) {
		t.Errorf("scopes = %v, want %v", tok.Scopes, want)
	}
	for _, s := range []string{ScopeWorkspaceRead, ScopeWorkspaceWrite, ScopeWorkspaceManage} {
		if tok.HasScope(s) {
			t.Errorf("an inspect token reads as %s", s)
		}
	}
	manage, _, err := svc.CreateAccessToken(ctx, patAlice, CreateAccessTokenInput{Name: "terraform", Scopes: []string{ScopeWorkspaceManage}})
	if err != nil {
		t.Fatal(err)
	}
	if manage.HasScope(ScopeWorkspaceInspect) {
		t.Error("a manage token reads as inspect")
	}
	for _, scopes := range [][]string{
		{ScopeWorkspaceInspect, ScopeWorkspaceManage},
		{ScopeWorkspaceInspect, ScopeWorkspaceRead},
		{ScopeWorkspaceInspect, ScopeWorkspaceWrite},
	} {
		_, _, err := svc.CreateAccessToken(ctx, patAlice, CreateAccessTokenInput{Name: "x", Scopes: scopes})
		var invalid *ErrInvalidSourceConfig
		if !errors.As(err, &invalid) || invalid.Field != "scopes" {
			t.Errorf("scopes %v: err = %v, want a scopes validation error", scopes, err)
		}
	}
	// The workspace's own tokens follow the same rule.
	wsTok, _, err := svc.CreateWorkspaceAccessToken(ctx, patAdmin, CreateAccessTokenInput{Name: "ci plan", Scopes: []string{ScopeWorkspaceInspect}})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(wsTok.Scopes, []string{ScopeWorkspaceInspect}) {
		t.Errorf("workspace token scopes = %v", wsTok.Scopes)
	}
}

func TestCreateAccessToken_RejectsServiceAccounts(t *testing.T) {
	svc, _, _ := newPATService(t)
	_, _, err := svc.CreateAccessToken(context.Background(), "admin/dlt-worker", CreateAccessTokenInput{Name: "n", Scopes: []string{ScopeWorkspaceRead}})
	if err == nil {
		t.Fatal("a service account minted an access token")
	}
}

func TestAuthenticateAccessToken(t *testing.T) {
	svc, store, clock := newPATService(t)
	ctx := context.Background()
	tok, secret := mustCreatePAT(t, svc, patAlice, ScopeWorkspaceRead)

	got, err := svc.AuthenticateAccessToken(ctx, secret)
	if err != nil {
		t.Fatalf("valid token: %v", err)
	}
	if got.ID != tok.ID || got.UserSub != patAlice || !got.HasScope(ScopeWorkspaceRead) || got.HasScope(ScopeWorkspaceWrite) {
		t.Errorf("authenticated %+v", got)
	}

	invalid := map[string]string{
		"empty":            "",
		"garbage":          "not-a-token",
		"jwt-shaped":       "eyJhbGciOiJFZERTQSJ9.e30.sig",
		"prefix only":      "ftw_",
		"wrong length":     secret[:len(secret)-1],
		"not hex":          "ftw_" + strings.Repeat("z", 64),
		"unknown":          "ftw_" + strings.Repeat("0", 64),
		"other case":       strings.ToUpper(secret),
		"trailing garbage": secret + "x",
	}
	for name, s := range invalid {
		if _, err := svc.AuthenticateAccessToken(ctx, s); !errors.Is(err, ErrInvalidAccessToken) {
			t.Errorf("%s: err = %v, want ErrInvalidAccessToken", name, err)
		}
	}

	// A token minted on another tenant's row must not authenticate here.
	foreign, foreignSecret := mustCreatePAT(t, svc, patBob, ScopeWorkspaceRead)
	store.mu.Lock()
	for i := range store.tokens {
		if store.tokens[i].ID == foreign.ID {
			store.tokens[i].CustomerSlug = "other"
		}
	}
	store.mu.Unlock()
	if _, err := svc.AuthenticateAccessToken(ctx, foreignSecret); !errors.Is(err, ErrInvalidAccessToken) {
		t.Errorf("foreign-tenant token: err = %v, want ErrInvalidAccessToken", err)
	}

	clock.advance(90*24*time.Hour - time.Second)
	if _, err := svc.AuthenticateAccessToken(ctx, secret); err != nil {
		t.Errorf("a second before expiry: %v", err)
	}
	clock.advance(time.Second)
	if _, err := svc.AuthenticateAccessToken(ctx, secret); !errors.Is(err, ErrInvalidAccessToken) {
		t.Errorf("at expiry: err = %v, want ErrInvalidAccessToken", err)
	}
}

func TestRevokeAccessToken(t *testing.T) {
	svc, _, _ := newPATService(t)
	ctx := context.Background()
	tok, secret := mustCreatePAT(t, svc, patAlice, ScopeWorkspaceRead)

	if err := svc.RevokeAccessToken(ctx, patBob, tok.ID); !errors.Is(err, ErrAccessTokenNotFound) {
		t.Errorf("revoking someone else's token: err = %v, want ErrAccessTokenNotFound", err)
	}
	if _, err := svc.AuthenticateAccessToken(ctx, secret); err != nil {
		t.Fatalf("token stopped working after a foreign revoke attempt: %v", err)
	}
	if err := svc.RevokeAccessToken(ctx, patAlice, tok.ID); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if _, err := svc.AuthenticateAccessToken(ctx, secret); !errors.Is(err, ErrInvalidAccessToken) {
		t.Errorf("revoked token: err = %v, want ErrInvalidAccessToken", err)
	}
	if err := svc.RevokeAccessToken(ctx, patAlice, tok.ID); err != nil {
		t.Errorf("second revoke should succeed: %v", err)
	}
	if err := svc.RevokeAccessToken(ctx, patAlice, ""); err == nil {
		t.Error("empty id accepted")
	}
}

func TestListAccessTokens_OwnTokensOnly(t *testing.T) {
	svc, _, _ := newPATService(t)
	ctx := context.Background()
	first, _ := mustCreatePAT(t, svc, patAlice, ScopeWorkspaceRead)
	second, _ := mustCreatePAT(t, svc, patAlice, ScopeWorkspaceWrite)
	mustCreatePAT(t, svc, patBob, ScopeWorkspaceRead)

	got, err := svc.ListAccessTokens(ctx, patAlice)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].ID != second.ID || got[1].ID != first.ID {
		t.Fatalf("list = %+v, want alice's two tokens newest first", got)
	}
}

func TestAuthenticateAccessToken_RecordsUseThrottled(t *testing.T) {
	svc, store, clock := newPATService(t)
	ctx := context.Background()
	tok, secret := mustCreatePAT(t, svc, patAlice, ScopeWorkspaceRead)

	lastUsed := func() *time.Time {
		store.mu.Lock()
		defer store.mu.Unlock()
		for _, t := range store.tokens {
			if t.ID == tok.ID {
				return t.LastUsedAt
			}
		}
		return nil
	}
	waitFor := func(want time.Time) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if lu := lastUsed(); lu != nil && lu.Equal(want) {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("last_used_at = %v, want %v", lastUsed(), want)
	}

	first := clock.Now()
	if _, err := svc.AuthenticateAccessToken(ctx, secret); err != nil {
		t.Fatal(err)
	}
	waitFor(first)

	clock.advance(10 * time.Second)
	if _, err := svc.AuthenticateAccessToken(ctx, secret); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if lu := lastUsed(); !lu.Equal(first) {
		t.Errorf("last_used_at rewritten within the throttle window: %v", lu)
	}

	clock.advance(time.Minute)
	if _, err := svc.AuthenticateAccessToken(ctx, secret); err != nil {
		t.Fatal(err)
	}
	waitFor(clock.Now())
}

func TestAuthenticateAccessToken_OwnerMustStillBeAMember(t *testing.T) {
	svc, store, _, members := newPATServiceWithMembers(t)
	ctx := context.Background()
	aliceTok, aliceSecret := mustCreatePAT(t, svc, patAlice, ScopeWorkspaceRead)
	_, aliceSecond := mustCreatePAT(t, svc, patAlice, ScopeWorkspaceWrite)
	_, bobSecret := mustCreatePAT(t, svc, patBob, ScopeWorkspaceRead)

	// An outage is not a removal: refused as a server error, nothing revoked.
	members.Fail(errors.New("casdoor is down"))
	_, err := svc.AuthenticateAccessToken(ctx, aliceSecret)
	if !errors.Is(err, ErrMembersUnavailable) || errors.Is(err, ErrInvalidAccessToken) {
		t.Fatalf("outage: err = %v, want ErrMembersUnavailable and not ErrInvalidAccessToken", err)
	}
	if got, _ := store.GetAccessTokenByHash(ctx, aliceTok.Hash); got.RevokedAt != nil {
		t.Fatal("an outage revoked a token")
	}
	members.Fail(nil)

	members.Remove(patAlice)
	if _, err := svc.AuthenticateAccessToken(ctx, aliceSecret); !errors.Is(err, ErrInvalidAccessToken) {
		t.Fatalf("removed owner: err = %v, want ErrInvalidAccessToken", err)
	}
	// Every one of the owner's tokens is marked, the unused one included;
	// nobody else's is.
	mine, _ := store.ListAccessTokens(ctx, "acme", patAlice)
	for _, tok := range mine {
		if tok.RevokedAt == nil || tok.RevokedReason != RevokedOwnerRemoved {
			t.Errorf("token %s: revoked_at %v reason %q, want owner_removed", tok.ID, tok.RevokedAt, tok.RevokedReason)
		}
	}
	if _, err := svc.AuthenticateAccessToken(ctx, aliceSecond); !errors.Is(err, ErrInvalidAccessToken) {
		t.Errorf("removed owner's second token: err = %v", err)
	}
	if _, err := svc.AuthenticateAccessToken(ctx, bobSecret); err != nil {
		t.Errorf("another member's token: %v", err)
	}

	// Coming back does not revive a revoked token: a returning person mints
	// a new one.
	members.Add(Member{Subject: patAlice, Name: "alice"})
	if _, err := svc.AuthenticateAccessToken(ctx, aliceSecret); !errors.Is(err, ErrInvalidAccessToken) {
		t.Errorf("re-added owner's old token: err = %v, want still revoked", err)
	}
}

func TestAuthenticateAccessToken_NoDirectoryRefusesEveryone(t *testing.T) {
	svc, store, _ := newPATService(t)
	tok, secret := mustCreatePAT(t, svc, patAlice, ScopeWorkspaceRead)
	svc.Members = nil
	_, err := svc.AuthenticateAccessToken(context.Background(), secret)
	if !errors.Is(err, ErrMembersUnavailable) {
		t.Fatalf("err = %v, want ErrMembersUnavailable", err)
	}
	// Missing wiring is not everybody leaving: nothing is revoked.
	if got, _ := store.GetAccessTokenByHash(context.Background(), tok.Hash); got.RevokedAt != nil {
		t.Fatal("a missing directory revoked a token")
	}
}

func TestCreateAccessToken_RefusesFormerMembers(t *testing.T) {
	svc, _, _, members := newPATServiceWithMembers(t)
	members.Remove(patBob)
	_, _, err := svc.CreateAccessToken(context.Background(), patBob, CreateAccessTokenInput{Name: "x", Scopes: []string{ScopeWorkspaceRead}})
	if !errors.Is(err, ErrNotMember) {
		t.Fatalf("err = %v, want ErrNotMember", err)
	}
}

func TestWorkspaceAccessTokens_AdminOnly(t *testing.T) {
	svc, _, _ := newPATService(t)
	ctx := context.Background()
	tok, _ := mustCreatePAT(t, svc, patAlice, ScopeWorkspaceRead)

	for _, who := range []core.UserID{patAlice, patBob, "customer-acme/stranger", "admin/dlt-worker"} {
		if _, err := svc.ListWorkspaceAccessTokens(ctx, who); err == nil {
			t.Errorf("%s listed the workspace's tokens", who)
		}
		if err := svc.RevokeWorkspaceAccessToken(ctx, who, tok.ID); err == nil {
			t.Errorf("%s revoked someone's token", who)
		}
		if ok, _ := svc.IsWorkspaceAdmin(ctx, who); ok {
			t.Errorf("%s is reported as an administrator", who)
		}
	}
	if err := svc.RevokeWorkspaceAccessToken(ctx, patBob, tok.ID); !errors.Is(err, ErrNotWorkspaceAdmin) {
		t.Errorf("member: err = %v, want ErrNotWorkspaceAdmin", err)
	}
	if ok, err := svc.IsWorkspaceAdmin(ctx, patAdmin); !ok || err != nil {
		t.Errorf("IsWorkspaceAdmin(admin) = %v, %v", ok, err)
	}
}

func TestWorkspaceAccessTokens_ListAndRevoke(t *testing.T) {
	svc, store, clock, members := newPATServiceWithMembers(t)
	ctx := context.Background()
	aliceTok, aliceSecret := mustCreatePAT(t, svc, patAlice, ScopeWorkspaceRead)
	bobTok, _ := mustCreatePAT(t, svc, patBob, ScopeWorkspaceWrite)
	clock.advance(time.Hour)

	// The administrator revokes alice's token: her next call is refused.
	if err := svc.RevokeWorkspaceAccessToken(ctx, patAdmin, aliceTok.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.AuthenticateAccessToken(ctx, aliceSecret); !errors.Is(err, ErrInvalidAccessToken) {
		t.Fatalf("after admin revoke: err = %v", err)
	}
	// Revoking again keeps the first revocation.
	clock.advance(time.Hour)
	if err := svc.RevokeAccessToken(ctx, patAlice, aliceTok.ID); err != nil {
		t.Fatal(err)
	}
	if err := svc.RevokeWorkspaceAccessToken(ctx, patAdmin, "00000000-0000-4000-8000-999999999999"); !errors.Is(err, ErrAccessTokenNotFound) {
		t.Errorf("unknown id: err = %v, want ErrAccessTokenNotFound", err)
	}

	// Bob leaves; the listing shows why his token no longer works, and
	// records it.
	members.Remove(patBob)
	list, err := svc.ListWorkspaceAccessTokens(ctx, patAdmin)
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 || list[0].ID != bobTok.ID || list[1].ID != aliceTok.ID {
		t.Fatalf("list = %+v, want bob's then alice's token", list)
	}
	if b := list[0]; b.Owner != nil || b.UserSub != patBob || b.RevokedReason != RevokedOwnerRemoved || b.RevokedAt == nil {
		t.Errorf("bob's token = owner %v sub %s reason %q revoked %v", b.Owner, b.UserSub, b.RevokedReason, b.RevokedAt)
	}
	if a := list[1]; a.Owner == nil || a.Owner.Label() != "Alice" || a.RevokedReason != RevokedByAdmin || !a.RevokedAt.Equal(clock.Now().Add(-time.Hour).UTC()) {
		t.Errorf("alice's token = owner %v reason %q revoked %v", a.Owner, a.RevokedReason, a.RevokedAt)
	}
	if stored, _ := store.GetAccessTokenByHash(ctx, bobTok.Hash); stored.RevokedReason != RevokedOwnerRemoved {
		t.Errorf("bob's stored reason = %q, want owner_removed", stored.RevokedReason)
	}

	// An outage fails the listing instead of revoking anybody.
	members.Fail(errors.New("down"))
	if _, err := svc.ListWorkspaceAccessTokens(ctx, patAdmin); !errors.Is(err, ErrMembersUnavailable) {
		t.Errorf("outage: err = %v, want ErrMembersUnavailable", err)
	}
}

// A workspace-owned token: only an administrator mints it, it acts as its own
// principal, it is not its creator's to list or revoke, and it outlives its
// creator — while the creator's own tokens do not.
func TestWorkspaceAccessToken_Lifecycle(t *testing.T) {
	svc, store, _, members := newPATServiceWithMembers(t)
	ctx := context.Background()

	if _, _, err := svc.CreateWorkspaceAccessToken(ctx, patAlice, CreateAccessTokenInput{Name: "ci", Scopes: []string{ScopeWorkspaceManage}}); !errors.Is(err, ErrNotWorkspaceAdmin) {
		t.Fatalf("a member minted a workspace token: %v", err)
	}
	tok, secret, err := svc.CreateWorkspaceAccessToken(ctx, patAdmin, CreateAccessTokenInput{Name: "ci", Scopes: []string{ScopeWorkspaceManage}})
	if err != nil {
		t.Fatal(err)
	}
	if !tok.WorkspaceOwned() || tok.UserSub != patAdmin {
		t.Fatalf("minted %+v, want a workspace-owned token created by admin", tok)
	}
	if p := tok.Principal(); p != core.UserID("ftw-token:"+tok.ID) || !IsTokenPrincipal(p) || p == patAdmin {
		t.Errorf("principal = %q", p)
	}
	_, personalSecret := mustCreatePAT(t, svc, patAdmin, ScopeWorkspaceRead)

	mine, err := svc.ListAccessTokens(ctx, patAdmin)
	if err != nil {
		t.Fatal(err)
	}
	if len(mine) != 1 || mine[0].WorkspaceOwned() {
		t.Errorf("creator's own list = %+v, want their one personal token", mine)
	}
	if err := svc.RevokeAccessToken(ctx, patAdmin, tok.ID); !errors.Is(err, ErrAccessTokenNotFound) {
		t.Errorf("creator revoking the workspace's token through their own list: %v", err)
	}

	// The creator leaves (and so stops being an administrator).
	members.Remove(patAdmin)
	members.Add(Member{Subject: "customer-acme/carol", Name: "carol", Admin: true})
	got, err := svc.AuthenticateAccessToken(ctx, secret)
	if err != nil {
		t.Fatalf("the workspace's token died with its creator: %v", err)
	}
	if got.Principal() != tok.Principal() {
		t.Errorf("authenticated as %q, want %q", got.Principal(), tok.Principal())
	}
	if _, err := svc.AuthenticateAccessToken(ctx, personalSecret); !errors.Is(err, ErrInvalidAccessToken) {
		t.Errorf("the creator's personal token outlived them: %v", err)
	}
	// The directory being down does not matter to a token nobody owns.
	members.Fail(errors.New("casdoor down"))
	if _, err := svc.AuthenticateAccessToken(ctx, secret); err != nil {
		t.Errorf("workspace token during a directory outage: %v", err)
	}
	members.Fail(nil)

	list, err := svc.ListWorkspaceAccessTokens(ctx, "customer-acme/carol")
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range list {
		if w.ID == tok.ID && (w.RevokedAt != nil || w.Owner != nil) {
			t.Errorf("admin list: workspace token %+v, want unrevoked with its creator gone", w)
		}
	}
	if stored, _ := store.GetAccessTokenByHash(ctx, tok.Hash); stored.RevokedAt != nil {
		t.Error("listing revoked the workspace's token")
	}

	// Another administrator ends it.
	if err := svc.RevokeWorkspaceAccessToken(ctx, "customer-acme/carol", tok.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.AuthenticateAccessToken(ctx, secret); !errors.Is(err, ErrInvalidAccessToken) {
		t.Errorf("revoked workspace token: %v", err)
	}
}

// A workspace-owned token is still bound to this deployment's workspace, and
// a kind this binary does not know is refused.
func TestWorkspaceAccessToken_Refusals(t *testing.T) {
	svc, store, _ := newPATService(t)
	ctx := context.Background()
	tok, secret, err := svc.CreateWorkspaceAccessToken(ctx, patAdmin, CreateAccessTokenInput{Name: "ci", Scopes: []string{ScopeWorkspaceRead}})
	if err != nil {
		t.Fatal(err)
	}
	set := func(f func(*AccessToken)) {
		store.mu.Lock()
		defer store.mu.Unlock()
		for i := range store.tokens {
			if store.tokens[i].ID == tok.ID {
				f(&store.tokens[i])
			}
		}
	}
	set(func(t *AccessToken) { t.CustomerSlug = "other" })
	if _, err := svc.AuthenticateAccessToken(ctx, secret); !errors.Is(err, ErrInvalidAccessToken) {
		t.Errorf("foreign workspace token: %v", err)
	}
	set(func(t *AccessToken) { t.CustomerSlug, t.OwnerKind = "acme", "robot" })
	if _, err := svc.AuthenticateAccessToken(ctx, secret); !errors.Is(err, ErrInvalidAccessToken) {
		t.Errorf("unknown owner kind: %v", err)
	}
	if _, _, err := svc.CreateWorkspaceAccessToken(ctx, patAdmin, CreateAccessTokenInput{Name: "ci", Scopes: []string{ScopeWorkspaceManage, ScopeWorkspaceRead}}); err == nil {
		t.Error("a workspace token took manage with read")
	}
}
