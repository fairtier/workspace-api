package server

import (
	"context"
	"errors"
	"net/http"
	"time"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	accesstokenv1 "github.com/fairtier/workspace-api/proto/access_token/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// AccessTokenServer implements access_token.v1.AccessTokenService: the
// sign-in-token-only surface through which a person mints, lists and revokes
// their workspace access tokens.
//
// A PAT must never reach these handlers. The auth interceptor refuses every
// access token on this service (it is not in accessTokenRPCs), and /mcp
// exposes no token tools — but "a leaked token cannot mint its own successor"
// is the property this whole surface rests on, so each handler also refuses a
// PAT itself rather than trusting the mux wiring to stay that way.
type AccessTokenServer struct {
	Service *workspace.AccessTokenService
}

// caller returns the authenticated interactive user, refusing PAT bearers.
func (s *AccessTokenServer) caller(ctx context.Context, h interface{ Header() http.Header }) (core.UserID, error) {
	if err := refuseAccessToken(ctx, h.Header()); err != nil {
		return "", connect.NewError(connect.CodePermissionDenied, errors.New("access tokens cannot manage access tokens; sign in interactively"))
	}
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return "", connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	return callerID, nil
}

func (s *AccessTokenServer) CreateAccessToken(ctx context.Context, req *connect.Request[accesstokenv1.CreateAccessTokenRequest]) (*connect.Response[accesstokenv1.CreateAccessTokenResponse], error) {
	callerID, err := s.caller(ctx, req)
	if err != nil {
		return nil, err
	}
	days := req.Msg.ExpiresInDays
	if days < 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("expires_in_days must not be negative"))
	}
	t, secret, err := s.Service.CreateAccessToken(ctx, callerID, workspace.CreateAccessTokenInput{
		Name:     req.Msg.Name,
		Scopes:   req.Msg.Scopes,
		Lifetime: time.Duration(days) * 24 * time.Hour,
	})
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&accesstokenv1.CreateAccessTokenResponse{
		Token:  accessTokenToPB(t),
		Secret: secret,
	}), nil
}

func (s *AccessTokenServer) CreateWorkspaceAccessToken(ctx context.Context, req *connect.Request[accesstokenv1.CreateWorkspaceAccessTokenRequest]) (*connect.Response[accesstokenv1.CreateWorkspaceAccessTokenResponse], error) {
	callerID, err := s.caller(ctx, req)
	if err != nil {
		return nil, err
	}
	days := req.Msg.ExpiresInDays
	if days < 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("expires_in_days must not be negative"))
	}
	t, secret, err := s.Service.CreateWorkspaceAccessToken(ctx, callerID, workspace.CreateAccessTokenInput{
		Name:     req.Msg.Name,
		Scopes:   req.Msg.Scopes,
		Lifetime: time.Duration(days) * 24 * time.Hour,
	})
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&accesstokenv1.CreateWorkspaceAccessTokenResponse{
		Token:  accessTokenToPB(t),
		Secret: secret,
	}), nil
}

func (s *AccessTokenServer) ListAccessTokens(ctx context.Context, req *connect.Request[accesstokenv1.ListAccessTokensRequest]) (*connect.Response[accesstokenv1.ListAccessTokensResponse], error) {
	callerID, err := s.caller(ctx, req)
	if err != nil {
		return nil, err
	}
	tokens, err := s.Service.ListAccessTokens(ctx, callerID)
	if err != nil {
		return nil, domainError(err)
	}
	// A member-list outage must not hide a person's own tokens: it only
	// means the administrator view is not offered until it is back.
	admin, err := s.Service.IsWorkspaceAdmin(ctx, callerID)
	if errors.Is(err, workspace.ErrMembersUnavailable) {
		admin = false
	} else if err != nil {
		return nil, domainError(err)
	}
	out := make([]*accesstokenv1.AccessToken, 0, len(tokens))
	for i := range tokens {
		out = append(out, accessTokenToPB(&tokens[i]))
	}
	return connect.NewResponse(&accesstokenv1.ListAccessTokensResponse{Tokens: out, CanAdminister: admin}), nil
}

func (s *AccessTokenServer) ListWorkspaceAccessTokens(ctx context.Context, req *connect.Request[accesstokenv1.ListWorkspaceAccessTokensRequest]) (*connect.Response[accesstokenv1.ListWorkspaceAccessTokensResponse], error) {
	callerID, err := s.caller(ctx, req)
	if err != nil {
		return nil, err
	}
	tokens, err := s.Service.ListWorkspaceAccessTokens(ctx, callerID)
	if err != nil {
		return nil, domainError(err)
	}
	out := make([]*accesstokenv1.AccessToken, 0, len(tokens))
	for i := range tokens {
		pb := accessTokenToPB(&tokens[i].AccessToken)
		pb.Owner = string(tokens[i].UserSub)
		if o := tokens[i].Owner; o != nil {
			pb.OwnerName = o.Label()
		}
		out = append(out, pb)
	}
	return connect.NewResponse(&accesstokenv1.ListWorkspaceAccessTokensResponse{Tokens: out}), nil
}

func (s *AccessTokenServer) RevokeWorkspaceAccessToken(ctx context.Context, req *connect.Request[accesstokenv1.RevokeWorkspaceAccessTokenRequest]) (*connect.Response[accesstokenv1.RevokeWorkspaceAccessTokenResponse], error) {
	callerID, err := s.caller(ctx, req)
	if err != nil {
		return nil, err
	}
	if err := s.Service.RevokeWorkspaceAccessToken(ctx, callerID, req.Msg.Id); err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&accesstokenv1.RevokeWorkspaceAccessTokenResponse{}), nil
}

func (s *AccessTokenServer) RevokeAccessToken(ctx context.Context, req *connect.Request[accesstokenv1.RevokeAccessTokenRequest]) (*connect.Response[accesstokenv1.RevokeAccessTokenResponse], error) {
	callerID, err := s.caller(ctx, req)
	if err != nil {
		return nil, err
	}
	if err := s.Service.RevokeAccessToken(ctx, callerID, req.Msg.Id); err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&accesstokenv1.RevokeAccessTokenResponse{}), nil
}

// accessTokenToPB projects a token's metadata. There is deliberately no field
// to put the hash in.
func accessTokenToPB(t *workspace.AccessToken) *accesstokenv1.AccessToken {
	pb := &accesstokenv1.AccessToken{
		Id:        t.ID,
		Name:      t.Name,
		Prefix:    t.Prefix,
		Scopes:    t.Scopes,
		CreatedAt: t.CreatedAt.UTC().Format(time.RFC3339),
		ExpiresAt: t.ExpiresAt.UTC().Format(time.RFC3339),
		OwnerKind: accesstokenv1.AccessTokenOwner_ACCESS_TOKEN_OWNER_PERSON,
	}
	if t.WorkspaceOwned() {
		pb.OwnerKind = accesstokenv1.AccessTokenOwner_ACCESS_TOKEN_OWNER_WORKSPACE
	}
	if t.LastUsedAt != nil {
		pb.LastUsedAt = t.LastUsedAt.UTC().Format(time.RFC3339)
	}
	if t.RevokedAt != nil {
		pb.RevokedAt = t.RevokedAt.UTC().Format(time.RFC3339)
		pb.RevokedReason = revokeReasonToPB(t.RevokedReason)
	}
	return pb
}

func revokeReasonToPB(r workspace.RevokeReason) accesstokenv1.RevokeReason {
	switch r {
	case workspace.RevokedByAdmin:
		return accesstokenv1.RevokeReason_REVOKE_REASON_ADMIN
	case workspace.RevokedOwnerRemoved:
		return accesstokenv1.RevokeReason_REVOKE_REASON_OWNER_REMOVED
	default:
		return accesstokenv1.RevokeReason_REVOKE_REASON_OWNER
	}
}
