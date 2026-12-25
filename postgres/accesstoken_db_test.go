package postgres

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// The access token store against a real, migrated database (TEST_DATABASE_URL,
// skipped when unset — see testDB). What a fake cannot show: the scopes
// round-trip through text[], the hash is the unique lookup key, and revoke and
// touch are scoped the way the service relies on.
func TestAccessTokenStore(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM access_tokens WHERE customer_slug = 'pat-test'`); err != nil {
		t.Fatal(err)
	}
	repo := &Repository{DB: db}
	ctx := context.Background()
	const alice core.UserID = "customer-pat-test/alice"

	secret := "ftw_" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	tok := &workspace.AccessToken{
		CustomerSlug: "pat-test",
		UserSub:      alice,
		Name:         "laptop",
		Prefix:       secret[:12],
		Hash:         workspace.HashAccessToken(secret),
		Scopes:       []string{workspace.ScopeWorkspaceRead, workspace.ScopeWorkspaceWrite},
		ExpiresAt:    time.Now().Add(time.Hour).UTC().Truncate(time.Microsecond),
	}
	if err := repo.CreateAccessToken(ctx, tok); err != nil {
		t.Fatalf("create: %v", err)
	}
	if tok.ID == "" || tok.CreatedAt.IsZero() {
		t.Fatalf("create did not set id/created_at: %+v", tok)
	}

	dup := *tok
	if err := repo.CreateAccessToken(ctx, &dup); err == nil {
		t.Error("a second row with the same hash was accepted")
	}

	got, err := repo.GetAccessTokenByHash(ctx, workspace.HashAccessToken(secret))
	if err != nil {
		t.Fatalf("get by hash: %v", err)
	}
	if got.ID != tok.ID || got.UserSub != alice || !slices.Equal(got.Scopes, tok.Scopes) || !got.ExpiresAt.Equal(tok.ExpiresAt) {
		t.Errorf("round trip: got %+v, want %+v", got, tok)
	}
	if got.LastUsedAt != nil || got.RevokedAt != nil {
		t.Errorf("fresh token has last_used/revoked set: %+v", got)
	}
	if _, err := repo.GetAccessTokenByHash(ctx, workspace.HashAccessToken(secret+"x")); !errors.Is(err, workspace.ErrAccessTokenNotFound) {
		t.Errorf("unknown hash: %v, want ErrAccessTokenNotFound", err)
	}

	used := time.Now().UTC().Truncate(time.Microsecond)
	if err := repo.TouchAccessToken(ctx, tok.ID, used); err != nil {
		t.Fatalf("touch: %v", err)
	}
	// An older, late-arriving touch must not move last_used_at backwards.
	if err := repo.TouchAccessToken(ctx, tok.ID, used.Add(-time.Minute)); err != nil {
		t.Fatalf("touch: %v", err)
	}

	list, err := repo.ListAccessTokens(ctx, "pat-test", alice)
	if err != nil || len(list) != 1 {
		t.Fatalf("list: %v, %v", list, err)
	}
	if list[0].LastUsedAt == nil || !list[0].LastUsedAt.Equal(used) {
		t.Errorf("last_used_at = %v, want %v", list[0].LastUsedAt, used)
	}
	if other, _ := repo.ListAccessTokens(ctx, "pat-test", "customer-pat-test/bob"); len(other) != 0 {
		t.Errorf("bob sees alice's tokens: %v", other)
	}

	if err := repo.RevokeAccessToken(ctx, "pat-test", "customer-pat-test/bob", tok.ID, used); !errors.Is(err, workspace.ErrAccessTokenNotFound) {
		t.Errorf("foreign revoke: %v, want ErrAccessTokenNotFound", err)
	}
	if err := repo.RevokeAccessToken(ctx, "pat-test", alice, "not-a-uuid", used); !errors.Is(err, workspace.ErrAccessTokenNotFound) {
		t.Errorf("malformed id: %v, want ErrAccessTokenNotFound", err)
	}
	if err := repo.RevokeAccessToken(ctx, "pat-test", alice, tok.ID, used); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if err := repo.RevokeAccessToken(ctx, "pat-test", alice, tok.ID, used.Add(time.Hour)); err != nil {
		t.Fatalf("second revoke: %v", err)
	}
	got, err = repo.GetAccessTokenByHash(ctx, workspace.HashAccessToken(secret))
	if err != nil || got.RevokedAt == nil || !got.RevokedAt.Equal(used) {
		t.Errorf("revoked_at = %v (%v), want the first revocation %v", got.RevokedAt, err, used)
	}
	if got.RevokedReason != workspace.RevokedByOwner {
		t.Errorf("revoked_reason = %q, want owner", got.RevokedReason)
	}
	// A later revocation by someone else keeps the first time and reason.
	if err := repo.RevokeWorkspaceAccessToken(ctx, "pat-test", tok.ID, used.Add(2*time.Hour), workspace.RevokedByAdmin); err != nil {
		t.Fatalf("admin revoke of a revoked token: %v", err)
	}
	got, _ = repo.GetAccessTokenByHash(ctx, workspace.HashAccessToken(secret))
	if !got.RevokedAt.Equal(used) || got.RevokedReason != workspace.RevokedByOwner {
		t.Errorf("after a second revocation: %v %q, want %v owner", got.RevokedAt, got.RevokedReason, used)
	}
}

// The workspace-wide operations an administrator and the owner-removal path
// use: they see every owner's tokens of one workspace and no other's.
func TestAccessTokenStore_Workspace(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM access_tokens WHERE customer_slug IN ('pat-ws', 'pat-other')`); err != nil {
		t.Fatal(err)
	}
	repo := &Repository{DB: db}
	ctx := context.Background()
	mint := func(slug string, owner core.UserID, n byte) *workspace.AccessToken {
		t.Helper()
		secret := "ftw_" + strings.Repeat(string("0123456789abcdef"[n%16]), 63) + string("0123456789abcdef"[n/16])
		tok := &workspace.AccessToken{
			CustomerSlug: slug, UserSub: owner, Name: "t", Prefix: secret[:12],
			Hash: workspace.HashAccessToken(secret), Scopes: []string{workspace.ScopeWorkspaceRead},
			ExpiresAt: time.Now().Add(time.Hour).UTC(),
		}
		if err := repo.CreateAccessToken(ctx, tok); err != nil {
			t.Fatal(err)
		}
		return tok
	}
	a1 := mint("pat-ws", "alice", 1)
	a2 := mint("pat-ws", "alice", 2)
	b1 := mint("pat-ws", "bob", 3)
	other := mint("pat-other", "alice", 4)

	list, err := repo.ListWorkspaceAccessTokens(ctx, "pat-ws")
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 3 || list[0].ID != b1.ID || list[2].ID != a1.ID {
		t.Fatalf("workspace list = %v, want bob's, alice's second, alice's first", list)
	}

	now := time.Now().UTC().Truncate(time.Microsecond)
	if err := repo.RevokeWorkspaceAccessToken(ctx, "pat-ws", a1.ID, now, workspace.RevokedByAdmin); err != nil {
		t.Fatal(err)
	}
	if err := repo.RevokeWorkspaceAccessToken(ctx, "pat-ws", other.ID, now, workspace.RevokedByAdmin); !errors.Is(err, workspace.ErrAccessTokenNotFound) {
		t.Errorf("revoking another workspace's token: %v, want ErrAccessTokenNotFound", err)
	}
	n, err := repo.RevokeOwnerAccessTokens(ctx, "pat-ws", "alice", now.Add(time.Minute), workspace.RevokedOwnerRemoved)
	if err != nil || n != 1 {
		t.Fatalf("revoke owner: %d, %v; want 1 (a1 was already revoked)", n, err)
	}
	reasons := map[string]workspace.RevokeReason{}
	list, _ = repo.ListWorkspaceAccessTokens(ctx, "pat-ws")
	for _, tok := range list {
		reasons[tok.ID] = tok.RevokedReason
	}
	if reasons[a1.ID] != workspace.RevokedByAdmin || reasons[a2.ID] != workspace.RevokedOwnerRemoved || reasons[b1.ID] != "" {
		t.Errorf("reasons = %v", reasons)
	}
	if got, _ := repo.GetAccessTokenByHash(ctx, other.Hash); got.RevokedAt != nil {
		t.Error("revoking an owner's tokens reached another workspace")
	}

	// A revocation recorded before the reason column existed reads as the
	// owner's.
	if _, err := db.Exec(`UPDATE access_tokens SET revoked_at = now(), revoked_reason = NULL WHERE id = $1`, b1.ID); err != nil {
		t.Fatal(err)
	}
	if got, _ := repo.GetAccessTokenByHash(ctx, b1.Hash); got.RevokedReason != workspace.RevokedByOwner {
		t.Errorf("legacy revocation reason = %q, want owner", got.RevokedReason)
	}
}

// A workspace-owned token is the workspace's: it is in the workspace list,
// never in its creator's own list, and neither its creator's revocation nor
// their removal reaches it.
func TestAccessTokenStore_WorkspaceOwned(t *testing.T) {
	db := testDB(t)
	if err := Migrate(db); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	if _, err := db.Exec(`DELETE FROM access_tokens WHERE customer_slug = 'pat-owned'`); err != nil {
		t.Fatal(err)
	}
	repo := &Repository{DB: db}
	ctx := context.Background()
	mint := func(kind workspace.TokenOwnerKind, n byte) *workspace.AccessToken {
		t.Helper()
		secret := "ftw_" + strings.Repeat("e", 62) + string("0123456789abcdef"[n%16]) + "1"
		tok := &workspace.AccessToken{
			CustomerSlug: "pat-owned", UserSub: "alice", OwnerKind: kind, Name: "t", Prefix: secret[:12],
			Hash: workspace.HashAccessToken(secret), Scopes: []string{workspace.ScopeWorkspaceManage},
			ExpiresAt: time.Now().Add(time.Hour).UTC(),
		}
		if err := repo.CreateAccessToken(ctx, tok); err != nil {
			t.Fatal(err)
		}
		return tok
	}
	personal := mint(workspace.TokenOwnedByPerson, 1)
	owned := mint(workspace.TokenOwnedByWorkspace, 2)
	legacy := mint("", 3) // a caller that sets no kind gets a person's token

	if got, _ := repo.GetAccessTokenByHash(ctx, owned.Hash); got == nil || !got.WorkspaceOwned() {
		t.Fatalf("read back %+v, want a workspace-owned token", got)
	}
	if got, _ := repo.GetAccessTokenByHash(ctx, legacy.Hash); got == nil || got.OwnerKind != workspace.TokenOwnedByPerson {
		t.Fatalf("token minted without a kind read back as %+v, want a person's", got)
	}
	mine, err := repo.ListAccessTokens(ctx, "pat-owned", "alice")
	if err != nil {
		t.Fatal(err)
	}
	for _, tok := range mine {
		if tok.ID == owned.ID {
			t.Error("the creator's own list holds the workspace's token")
		}
	}
	if len(mine) != 2 {
		t.Errorf("creator's list has %d tokens, want 2", len(mine))
	}
	now := time.Now().UTC()
	if err := repo.RevokeAccessToken(ctx, "pat-owned", "alice", owned.ID, now); !errors.Is(err, workspace.ErrAccessTokenNotFound) {
		t.Errorf("creator revoking the workspace's token: %v, want ErrAccessTokenNotFound", err)
	}
	if n, err := repo.RevokeOwnerAccessTokens(ctx, "pat-owned", "alice", now, workspace.RevokedOwnerRemoved); err != nil || n != 2 {
		t.Errorf("revoke the creator's tokens: %d, %v; want 2", n, err)
	}
	if got, _ := repo.GetAccessTokenByHash(ctx, owned.Hash); got.RevokedAt != nil {
		t.Error("the creator's removal revoked the workspace's token")
	}
	if got, _ := repo.GetAccessTokenByHash(ctx, personal.Hash); got.RevokedAt == nil {
		t.Error("the creator's own token survived their removal")
	}
	if err := repo.RevokeWorkspaceAccessToken(ctx, "pat-owned", owned.ID, now, workspace.RevokedByAdmin); err != nil {
		t.Errorf("an administrator revoking the workspace's token: %v", err)
	}
	if _, err := db.Exec(`UPDATE access_tokens SET owner_kind = 'robot' WHERE id = $1`, personal.ID); err == nil {
		t.Error("the column took an unknown owner kind")
	}
}
