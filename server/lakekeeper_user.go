package server

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	lakekeeperuserv1 "github.com/fairtier/workspace-api/proto/lakekeeper_user/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// LakekeeperUserServer implements the ConnectRPC LakekeeperUserService handler.
type LakekeeperUserServer struct {
	Service *workspace.LakekeeperUserService
}

func (s *LakekeeperUserServer) AddUser(ctx context.Context, req *connect.Request[lakekeeperuserv1.AddUserRequest]) (*connect.Response[lakekeeperuserv1.AddUserResponse], error) {
	if err := refuseAccessToken(ctx, req.Header()); err != nil {
		return nil, err
	}
	if req.Msg.Name == "" || req.Msg.Role == "" || req.Msg.WarehouseName == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("name, role, and warehouse_name are required"))
	}

	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	result, err := s.Service.AddUser(ctx, callerID, req.Msg.Name, req.Msg.Role, req.Msg.WarehouseName)
	if err != nil {
		return nil, domainError(err)
	}

	return connect.NewResponse(&lakekeeperuserv1.AddUserResponse{
		User:         lakekeeperUserProto(result),
		ClientId:     result.ClientID,
		ClientSecret: result.ClientSecret,
	}), nil
}

func (s *LakekeeperUserServer) RemoveUser(ctx context.Context, req *connect.Request[lakekeeperuserv1.RemoveUserRequest]) (*connect.Response[lakekeeperuserv1.RemoveUserResponse], error) {
	if err := refuseAccessToken(ctx, req.Header()); err != nil {
		return nil, err
	}
	if req.Msg.UserId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("user_id is required"))
	}

	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	pre, err := requiredVersion(req.Msg.ExpectedVersion)
	if err != nil {
		return nil, err
	}
	if err := s.Service.RemoveUser(ctx, callerID, req.Msg.UserId, pre); err != nil {
		return nil, domainError(err)
	}

	return connect.NewResponse(&lakekeeperuserv1.RemoveUserResponse{}), nil
}

func (s *LakekeeperUserServer) ListUsers(ctx context.Context, req *connect.Request[lakekeeperuserv1.ListUsersRequest]) (*connect.Response[lakekeeperuserv1.ListUsersResponse], error) {
	if err := refuseAccessToken(ctx, req.Header()); err != nil {
		return nil, err
	}
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	results, err := s.Service.ListUsers(ctx, callerID)
	if err != nil {
		return nil, domainError(err)
	}

	users := make([]*lakekeeperuserv1.LakekeeperUser, 0, len(results))
	for i := range results {
		users = append(users, lakekeeperUserProto(&results[i]))
	}

	return connect.NewResponse(&lakekeeperuserv1.ListUsersResponse{
		Users: users,
	}), nil
}

func (s *LakekeeperUserServer) GetUser(ctx context.Context, req *connect.Request[lakekeeperuserv1.GetUserRequest]) (*connect.Response[lakekeeperuserv1.GetUserResponse], error) {
	if err := refuseAccessToken(ctx, req.Header()); err != nil {
		return nil, err
	}
	if (req.Msg.Id == "") == (req.Msg.Name == "") {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("exactly one of id and name is required"))
	}
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	u, err := s.Service.GetUser(ctx, callerID, req.Msg.Id, req.Msg.Name)
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&lakekeeperuserv1.GetUserResponse{User: lakekeeperUserProto(u)}), nil
}

func (s *LakekeeperUserServer) UpdateUser(ctx context.Context, req *connect.Request[lakekeeperuserv1.UpdateUserRequest]) (*connect.Response[lakekeeperuserv1.UpdateUserResponse], error) {
	if err := refuseAccessToken(ctx, req.Header()); err != nil {
		return nil, err
	}
	if req.Msg.UserId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("user_id is required"))
	}
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	pre, err := requiredVersion(req.Msg.ExpectedVersion)
	if err != nil {
		return nil, err
	}
	u, err := s.Service.UpdateUser(ctx, callerID, req.Msg.UserId, req.Msg.Role, req.Msg.WarehouseName, pre)
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&lakekeeperuserv1.UpdateUserResponse{User: lakekeeperUserProto(u)}), nil
}

func (s *LakekeeperUserServer) RotateUserSecret(ctx context.Context, req *connect.Request[lakekeeperuserv1.RotateUserSecretRequest]) (*connect.Response[lakekeeperuserv1.RotateUserSecretResponse], error) {
	if err := refuseAccessToken(ctx, req.Header()); err != nil {
		return nil, err
	}
	if req.Msg.UserId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("user_id is required"))
	}
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	pre, err := requiredVersion(req.Msg.ExpectedVersion)
	if err != nil {
		return nil, err
	}
	u, err := s.Service.RotateUserSecret(ctx, callerID, req.Msg.UserId, pre)
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&lakekeeperuserv1.RotateUserSecretResponse{
		User:         lakekeeperUserProto(u),
		ClientId:     u.ClientID,
		ClientSecret: u.ClientSecret,
	}), nil
}

func lakekeeperUserProto(r *workspace.LakekeeperUserResult) *lakekeeperuserv1.LakekeeperUser {
	return &lakekeeperuserv1.LakekeeperUser{
		Id:        r.ID,
		Name:      r.Name,
		Role:      r.Role,
		Warehouse: r.Warehouse,
		ClientId:  r.ClientID,
		Version:   versionToPB(r.Version),
	}
}
