package server

import (
	"context"
	"encoding/json"
	"testing"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	connectionv1 "github.com/fairtier/workspace-api/proto/connection/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// oneConnection is a ConnectionStore holding one google connection.
type oneConnection struct{ c workspace.Connection }

func (o *oneConnection) CreateConnection(context.Context, *workspace.Connection) error { return nil }

func (o *oneConnection) GetConnection(_ context.Context, _, id string) (*workspace.Connection, error) {
	if id != o.c.ID {
		return nil, workspace.ErrConnectionNotFound
	}
	c := o.c
	return &c, nil
}

func (o *oneConnection) GetConnectionByName(context.Context, string, string) (*workspace.Connection, error) {
	return nil, workspace.ErrConnectionNotFound
}

func (o *oneConnection) ListConnections(context.Context, string) ([]workspace.Connection, error) {
	return []workspace.Connection{o.c}, nil
}

func (o *oneConnection) DeleteConnection(context.Context, string, string, workspace.Precondition) error {
	return nil
}

func (o *oneConnection) UpdateConnectionDisplayName(_ context.Context, _, _, name string, _ workspace.Precondition) (int64, error) {
	o.c.DisplayName = name
	o.c.Version++
	return o.c.Version, nil
}

func (o *oneConnection) ReauthorizeConnection(_ context.Context, _, _ string, creds json.RawMessage, pre workspace.Precondition) (int64, error) {
	if err := pre.Check("connection", o.c.Version); err != nil {
		return 0, err
	}
	o.c.Credentials = creds
	o.c.Version++
	return o.c.Version, nil
}

// oneGrant redeems one grant.
type oneGrant struct{ stubGrantStore }

func (oneGrant) ConsumeGoogleOAuthGrant(_ context.Context, id, slug string) (*workspace.GoogleOAuthGrant, error) {
	return &workspace.GoogleOAuthGrant{GrantID: id, CustomerSlug: slug, RefreshToken: "rt-new", Email: "alice@example.com"}, nil
}

// A re-authorization re-renders the pipelines, whose credential files carry
// the connection's token; a rename alone does not.
func TestUpdateConnection_GrantConvergesPipelines(t *testing.T) {
	store := &oneConnection{c: workspace.Connection{ID: "c1", CustomerSlug: "acme", Type: workspace.ConnectionTypeGoogle, Name: "alice", DisplayName: "Alice", Credentials: []byte(`{"refresh_token":"rt-old","email":"alice@example.com"}`), Version: 1}}
	mirror := &stubPipelineMirror{}
	s := &ConnectionServer{
		Workspaces: &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme"}},
		Service:    &workspace.ConnectionService{Connections: store, GoogleOAuth: &oneGrant{}},
		Mirror:     mirror,
	}
	ctx := core.ContextWithUserID(context.Background(), "u1")
	if _, err := s.UpdateConnection(ctx, connect.NewRequest(&connectionv1.UpdateConnectionRequest{Id: "c1", DisplayName: "Alice A", ExpectedVersion: "1"})); err != nil {
		t.Fatal(err)
	}
	if len(mirror.synced) != 0 {
		t.Fatalf("a rename converged: %v", mirror.synced)
	}
	req := &connectionv1.UpdateConnectionRequest{Id: "c1", ExpectedVersion: "2", Source: &connectionv1.UpdateConnectionRequest_GoogleGrantId{GoogleGrantId: "g1"}}
	if _, err := s.UpdateConnection(ctx, connect.NewRequest(req)); err != nil {
		t.Fatal(err)
	}
	if len(mirror.synced) != 1 || mirror.synced[0] != "acme" {
		t.Fatalf("synced = %v, want one converge after the re-authorization", mirror.synced)
	}
}
