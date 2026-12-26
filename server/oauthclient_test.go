package server

import (
	"context"
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/crypto"
	oauthclientv1 "github.com/fairtier/workspace-api/proto/oauthclient/v1"
	"github.com/fairtier/workspace-api/workspace"
)

type stubPipelineMirror struct {
	synced []string
	err    error
}

func (m *stubPipelineMirror) SyncCustomer(_ context.Context, slug string, _ *workspace.CommitAuthor) error {
	m.synced = append(m.synced, slug)
	return m.err
}

func testOAuthClientServer(mirror workspace.PipelineMirrorer) (*OAuthClientServer, *stubOAuthClientStore) {
	clients := testCustomerClients()
	return &OAuthClientServer{
		Workspaces: &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme"}},
		Clients:    clients,
		Mirror:     mirror,
	}, clients
}

// Saving or deleting the pair must re-render the pipelines repo: the .age
// files carry the injected pair, so without a converge a rotated secret only
// reaches each pipeline on that pipeline's own next save.
func TestSetOAuthClientConvergesPipelines(t *testing.T) {
	mirror := &stubPipelineMirror{}
	s, _ := testOAuthClientServer(mirror)
	ctx := core.ContextWithUserID(context.Background(), "u1")

	_, err := s.SetOAuthClient(ctx, connect.NewRequest(&oauthclientv1.SetOAuthClientRequest{
		ClientId: "cid", ClientSecret: "csecret", ExpectedVersion: "0",
	}))
	if err != nil {
		t.Fatalf("SetOAuthClient: %v", err)
	}
	if len(mirror.synced) != 1 || mirror.synced[0] != "acme" {
		t.Fatalf("synced = %v, want one converge for acme", mirror.synced)
	}
}

func TestDeleteOAuthClientConvergesPipelines(t *testing.T) {
	mirror := &stubPipelineMirror{}
	s, _ := testOAuthClientServer(mirror)
	ctx := core.ContextWithUserID(context.Background(), "u1")

	if _, err := s.DeleteOAuthClient(ctx, connect.NewRequest(&oauthclientv1.DeleteOAuthClientRequest{ExpectedVersion: "0"})); err != nil {
		t.Fatalf("DeleteOAuthClient: %v", err)
	}
	if len(mirror.synced) != 1 || mirror.synced[0] != "acme" {
		t.Fatalf("synced = %v, want one converge for acme", mirror.synced)
	}
}

// A failed converge is logged, never surfaced: the pair itself was stored,
// and the next pipeline save retries the render.
func TestSetOAuthClientConvergeFailureDoesNotFailSave(t *testing.T) {
	mirror := &stubPipelineMirror{err: errors.New("gitea down")}
	s, _ := testOAuthClientServer(mirror)
	ctx := core.ContextWithUserID(context.Background(), "u1")

	if _, err := s.SetOAuthClient(ctx, connect.NewRequest(&oauthclientv1.SetOAuthClientRequest{
		ClientId: "cid", ClientSecret: "csecret", ExpectedVersion: "0",
	})); err != nil {
		t.Fatalf("SetOAuthClient with failing mirror: %v", err)
	}
}

// A failed store write must not trigger a converge — there is nothing new to
// render, and the old files are still correct.
func TestSetOAuthClientStoreErrorSkipsConverge(t *testing.T) {
	mirror := &stubPipelineMirror{}
	s, clients := testOAuthClientServer(mirror)
	clients.err = errors.New("db down")
	ctx := core.ContextWithUserID(context.Background(), "u1")

	if _, err := s.SetOAuthClient(ctx, connect.NewRequest(&oauthclientv1.SetOAuthClientRequest{
		ClientId: "cid", ClientSecret: "csecret", ExpectedVersion: "0",
	})); err == nil {
		t.Fatal("SetOAuthClient with failing store: want error")
	}
	if len(mirror.synced) != 0 {
		t.Fatalf("synced = %v, want no converge after a failed upsert", mirror.synced)
	}
}

// Nil mirror (converge not wired) must keep working — central before the
// go.mod bump, and any deployment that renders elsewhere.
func TestSetOAuthClientNilMirror(t *testing.T) {
	s, _ := testOAuthClientServer(nil)
	ctx := core.ContextWithUserID(context.Background(), "u1")

	if _, err := s.SetOAuthClient(ctx, connect.NewRequest(&oauthclientv1.SetOAuthClientRequest{
		ClientId: "cid", ClientSecret: "csecret", ExpectedVersion: "0",
	})); err != nil {
		t.Fatalf("SetOAuthClient with nil mirror: %v", err)
	}
}

// The read shows the pair's version and a fingerprint of its secret, never
// the secret; a stale write is ABORTED.
func TestOAuthClient_VersionAndFingerprint(t *testing.T) {
	s, clients := testOAuthClientServer(nil)
	s.Fingerprints = &workspace.SecretFingerprints{FP: crypto.NewHMACFingerprinter([]byte("test-key")), Keyed: true}
	clients.client.Version = 42
	ctx := core.ContextWithUserID(context.Background(), "u1")
	res, err := s.GetOAuthClient(ctx, connect.NewRequest(&oauthclientv1.GetOAuthClientRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	if res.Msg.Version != "42" || res.Msg.ClientSecretFingerprint == "" || strings.Contains(res.Msg.String(), "csecret") {
		t.Fatalf("read = %v", res.Msg)
	}

	clients.err = &workspace.ErrVersionConflict{Kind: "oauth_client", Current: 42}
	_, err = s.SetOAuthClient(ctx, connect.NewRequest(&oauthclientv1.SetOAuthClientRequest{ClientId: "cid", ClientSecret: "x", ExpectedVersion: "41"}))
	if connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("stale set: %v", err)
	}
	_, err = s.DeleteOAuthClient(ctx, connect.NewRequest(&oauthclientv1.DeleteOAuthClientRequest{ExpectedVersion: "41"}))
	if connect.CodeOf(err) != connect.CodeAborted {
		t.Fatalf("stale delete: %v", err)
	}
	if _, err := s.SetOAuthClient(ctx, connect.NewRequest(&oauthclientv1.SetOAuthClientRequest{ClientId: "cid", ClientSecret: "x", ExpectedVersion: "-1"})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("bad version: %v", err)
	}

	clients.client, clients.err = nil, nil
	res, err = s.GetOAuthClient(ctx, connect.NewRequest(&oauthclientv1.GetOAuthClientRequest{}))
	if err != nil || res.Msg.Version != "0" || res.Msg.Configured {
		t.Fatalf("none = %v, %v; want version 0", res.Msg, err)
	}
}
