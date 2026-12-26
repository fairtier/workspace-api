package server

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	connectionv1 "github.com/fairtier/workspace-api/proto/connection/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// ConnectionServer implements the ConnectRPC ConnectionService handler: the
// Console's workspace-level Connections ("connect Google once"), consumed by
// pipelines (by reference) and by the box query engine (as minted tokens).
//
// The tenant is resolved from the caller's JWT on every call, so a user can
// only ever read or write their own workspace's connections.
type ConnectionServer struct {
	Workspaces workspace.Resolver
	Service    *workspace.ConnectionService
	// Mirror, when set, re-renders the tenant's pipelines repo after a
	// connection's authorization changes (a delete, a reconnect, an update
	// with a grant): each pipeline's .age file carries the connection's
	// token, so without it a pipeline keeps running on the old one until an
	// unrelated save. Best-effort, same contract as the other mirror call
	// sites.
	Mirror workspace.PipelineMirrorer
	// Fingerprints fingerprints the stored authorization a read shows; nil
	// shows none.
	Fingerprints *workspace.SecretFingerprints
	Logger       *slog.Logger
}

func (s *ConnectionServer) ListConnections(ctx context.Context, _ *connect.Request[connectionv1.ListConnectionsRequest]) (*connect.Response[connectionv1.ListConnectionsResponse], error) {
	slug, err := s.resolve(ctx)
	if err != nil {
		return nil, err
	}
	conns, err := s.Service.ListConnections(ctx, slug)
	if err != nil {
		return nil, connectionErr(err)
	}
	out := &connectionv1.ListConnectionsResponse{}
	for i := range conns {
		out.Connections = append(out.Connections, s.toProto(&conns[i]))
	}
	return connect.NewResponse(out), nil
}

func (s *ConnectionServer) GetConnection(ctx context.Context, req *connect.Request[connectionv1.GetConnectionRequest]) (*connect.Response[connectionv1.GetConnectionResponse], error) {
	slug, err := s.resolve(ctx)
	if err != nil {
		return nil, err
	}
	if (req.Msg.Id == "") == (req.Msg.Slug == "") {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("exactly one of id and slug is required"))
	}
	c, err := s.Service.GetConnection(ctx, slug, req.Msg.Id, req.Msg.Slug)
	if err != nil {
		return nil, connectionErr(err)
	}
	return connect.NewResponse(&connectionv1.GetConnectionResponse{Connection: s.toProto(c)}), nil
}

func (s *ConnectionServer) UpdateConnection(ctx context.Context, req *connect.Request[connectionv1.UpdateConnectionRequest]) (*connect.Response[connectionv1.UpdateConnectionResponse], error) {
	slug, err := s.resolve(ctx)
	if err != nil {
		return nil, err
	}
	if req.Msg.Id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id is required"))
	}
	pre, err := expectedVersion(req.Msg.ExpectedVersion)
	if err != nil {
		return nil, err
	}
	var opts []workspace.ConnectionUpdateOption
	if grant := req.Msg.GetGoogleGrantId(); grant != "" {
		opts = append(opts, workspace.WithGoogleGrant(grant))
	}
	if len(opts) > 0 {
		// Also when the update fails: a rename refused after the grant's
		// credentials were written leaves them written.
		defer s.convergePipelines(ctx, slug, "post-reauthorize pipeline mirror sync")
	}
	c, err := s.Service.UpdateConnection(ctx, slug, req.Msg.Id, req.Msg.DisplayName, req.Msg.Slug, pre, opts...)
	if err != nil {
		return nil, connectionErr(err)
	}
	return connect.NewResponse(&connectionv1.UpdateConnectionResponse{Connection: s.toProto(c)}), nil
}

func (s *ConnectionServer) CreateConnection(ctx context.Context, req *connect.Request[connectionv1.CreateConnectionRequest]) (*connect.Response[connectionv1.CreateConnectionResponse], error) {
	slug, err := s.resolve(ctx)
	if err != nil {
		return nil, err
	}

	grantID := req.Msg.GetGoogleGrantId()
	if grantID == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("a connection source is required (google_grant_id)"))
	}
	display := req.Msg.DisplayName
	if display == "" {
		display = req.Msg.Name
	}
	c, err := s.Service.CreateGoogleConnection(ctx, slug, grantID, workspace.ConnectionNames{DisplayName: display, Name: req.Msg.Slug})
	if err != nil {
		return nil, connectionErr(err)
	}
	if s.Logger != nil {
		// Id and name only; the credentials never reach a log line.
		s.Logger.InfoContext(ctx, "connection created", "slug", slug, "connection", c.ID, "type", c.Type)
	}
	// A create may have re-authorized an existing connection (the same
	// account signing in again), whose pipelines carry its old token; for a
	// new connection the converge has nothing to write.
	s.convergePipelines(ctx, slug, "post-connect pipeline mirror sync")
	return connect.NewResponse(&connectionv1.CreateConnectionResponse{Connection: s.toProto(c)}), nil
}

func (s *ConnectionServer) DeleteConnection(ctx context.Context, req *connect.Request[connectionv1.DeleteConnectionRequest]) (*connect.Response[connectionv1.DeleteConnectionResponse], error) {
	slug, err := s.resolve(ctx)
	if err != nil {
		return nil, err
	}
	if req.Msg.Id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id is required"))
	}
	pre, err := expectedVersion(req.Msg.ExpectedVersion)
	if err != nil {
		return nil, err
	}
	if err := s.Service.DeleteConnection(ctx, slug, req.Msg.Id, pre); err != nil {
		return nil, connectionErr(err)
	}
	if s.Logger != nil {
		s.Logger.InfoContext(ctx, "connection deleted", "slug", slug, "connection", req.Msg.Id)
	}
	// Best-effort converge so any pipeline .age file that referenced the
	// connection is re-rendered without a resolvable token.
	s.convergePipelines(ctx, slug, "post-delete pipeline mirror sync")
	return connect.NewResponse(&connectionv1.DeleteConnectionResponse{}), nil
}

// convergePipelines re-renders the tenant's pipeline files, best effort: the
// change itself is saved, and the next save or converge retries the render.
func (s *ConnectionServer) convergePipelines(ctx context.Context, slug, what string) {
	if s.Mirror == nil {
		return
	}
	mctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if err := s.Mirror.SyncCustomer(mctx, slug, nil); err != nil && s.Logger != nil {
		s.Logger.WarnContext(ctx, what, "slug", slug, "err", err)
	}
}

// resolve binds the caller to their workspace.
func (s *ConnectionServer) resolve(ctx context.Context) (string, error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return "", connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return "", connect.NewError(connect.CodePermissionDenied, errors.New("no workspace for this user"))
	}
	return ws.Slug, nil
}

// connectionErr maps domain sentinels onto Connect codes.
func connectionErr(err error) error {
	if cerr, ok := validationDomainError(err); ok {
		return cerr
	}
	switch {
	case errors.Is(err, workspace.ErrConnectionNotFound):
		return connect.NewError(connect.CodeNotFound, err)
	case errors.Is(err, workspace.ErrConnectionAlreadyExists):
		return connect.NewError(connect.CodeAlreadyExists, err)
	case errors.Is(err, workspace.ErrConnectionInUse):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, workspace.ErrOAuthGrantNotFound):
		return connect.NewError(connect.CodeInvalidArgument, errors.New("the Google sign-in expired or was already used; please reconnect"))
	case errors.Is(err, workspace.ErrConnectionsNotConfigured):
		return connect.NewError(connect.CodeUnimplemented, err)
	default:
		return connect.NewError(connect.CodeInternal, err)
	}
}

// toProto is connectionProto with the fingerprint of the stored
// authorization.
func (s *ConnectionServer) toProto(c *workspace.Connection) *connectionv1.Connection {
	out := connectionProto(c)
	out.CredentialsFingerprint = s.Fingerprints.Of("connection", "credentials", c.Credentials)
	return out
}

func connectionProto(c *workspace.Connection) *connectionv1.Connection {
	out := &connectionv1.Connection{
		Id:          c.ID,
		Type:        c.Type,
		Name:        c.DisplayName,
		DisplayName: c.DisplayName,
		Slug:        c.Name,
		Status:      c.Status,
		Email:       c.GoogleEmail(),
		Scopes:      c.GoogleScopes(),
		Version:     versionToPB(c.Version),
	}
	if !c.CreatedAt.IsZero() {
		out.CreatedAt = c.CreatedAt.UTC().Format(time.RFC3339)
	}
	return out
}
