package server

import (
	"cmp"
	"context"
	"errors"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	warehousev1 "github.com/fairtier/workspace-api/proto/warehouse/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// WarehouseServer implements the ConnectRPC WarehouseService handler.
type WarehouseServer struct {
	Service *workspace.WarehouseService
}

func (s *WarehouseServer) ListWarehouses(ctx context.Context, _ *connect.Request[warehousev1.ListWarehousesRequest]) (*connect.Response[warehousev1.ListWarehousesResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	warehouses, err := s.Service.ListWarehouses(ctx, callerID)
	if err != nil {
		return nil, domainError(err)
	}

	out := make([]*warehousev1.Warehouse, 0, len(warehouses))
	for i := range warehouses {
		out = append(out, warehouseProto(&warehouses[i]))
	}

	return connect.NewResponse(&warehousev1.ListWarehousesResponse{
		Warehouses: out,
	}), nil
}

func (s *WarehouseServer) GetWarehouse(ctx context.Context, req *connect.Request[warehousev1.GetWarehouseRequest]) (*connect.Response[warehousev1.GetWarehouseResponse], error) {
	if (req.Msg.Id == "") == (req.Msg.Slug == "") {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("exactly one of id and slug is required"))
	}
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	w, err := s.Service.GetWarehouse(ctx, callerID, req.Msg.Id, req.Msg.Slug)
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&warehousev1.GetWarehouseResponse{Warehouse: warehouseProto(w)}), nil
}

func (s *WarehouseServer) UpdateWarehouse(ctx context.Context, req *connect.Request[warehousev1.UpdateWarehouseRequest]) (*connect.Response[warehousev1.UpdateWarehouseResponse], error) {
	if req.Msg.Id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id is required"))
	}
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	pre, err := expectedVersion(req.Msg.ExpectedVersion)
	if err != nil {
		return nil, err
	}
	var opts []workspace.WarehouseUpdateOption
	if c := req.Msg.StorageCredential; c != nil {
		opts = append(opts, workspace.WithStorageCredential(core.S3Config{
			AccessKeyID:         c.AccessKeyId,
			SecretAccessKey:     c.SecretAccessKey,
			CloudflareAPIToken:  c.CloudflareApiToken,
			CloudflareAccountID: c.CloudflareAccountId,
		}))
	}
	w, err := s.Service.UpdateWarehouse(ctx, callerID, req.Msg.Id, req.Msg.DisplayName, req.Msg.Slug, pre, opts...)
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&warehousev1.UpdateWarehouseResponse{Warehouse: warehouseProto(w)}), nil
}

func (s *WarehouseServer) DeleteWarehouse(ctx context.Context, req *connect.Request[warehousev1.DeleteWarehouseRequest]) (*connect.Response[warehousev1.DeleteWarehouseResponse], error) {
	if req.Msg.Id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id is required"))
	}
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	pre, err := expectedVersion(req.Msg.ExpectedVersion)
	if err != nil {
		return nil, err
	}
	if err := s.Service.DeleteWarehouse(ctx, callerID, req.Msg.Id, pre); err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&warehousev1.DeleteWarehouseResponse{}), nil
}

func (s *WarehouseServer) CreateWarehouse(ctx context.Context, req *connect.Request[warehousev1.CreateWarehouseRequest]) (*connect.Response[warehousev1.CreateWarehouseResponse], error) {
	slug := req.Msg.Slug
	if slug == "" {
		slug = req.Msg.Name
	}
	if slug == "" && req.Msg.DisplayName == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("a slug or a display name is required"))
	}

	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	var customS3 *core.S3Config
	if req.Msg.S3 != nil {
		s3 := warehouseS3ToCore(req.Msg.S3)
		customS3 = &s3
	}

	names := workspace.WarehouseNames{Name: slug, DisplayName: req.Msg.DisplayName}
	warehouse, err := s.Service.CreateWarehouse(ctx, callerID, names, req.Msg.KeyPrefix, customS3)
	if err != nil {
		return nil, domainError(err)
	}

	return connect.NewResponse(&warehousev1.CreateWarehouseResponse{
		Warehouse: warehouseProto(warehouse),
	}), nil
}

// warehouseProto is the wire form of a warehouse; name repeats the slug for
// clients that know no slug.
func warehouseProto(w *core.Warehouse) *warehousev1.Warehouse {
	return &warehousev1.Warehouse{
		Id:                           w.ID,
		Name:                         w.Name,
		Slug:                         w.Name,
		DisplayName:                  cmp.Or(w.DisplayName, w.Name),
		Version:                      versionToPB(w.Version),
		Storage:                      warehouseStorageProto(w.Storage),
		StorageCredentialFingerprint: w.CredentialFingerprint,
		IsDefault:                    w.IsDefault,
	}
}

// warehouseStorageProto is the wire form of a warehouse's storage; nil for
// none.
func warehouseStorageProto(st *core.WarehouseStorage) *warehousev1.WarehouseStorage {
	if st == nil {
		return nil
	}
	return &warehousev1.WarehouseStorage{
		Bucket:                   st.Bucket,
		KeyPrefix:                st.KeyPrefix,
		Endpoint:                 st.Endpoint,
		Region:                   st.Region,
		PathStyleAccess:          st.PathStyleAccess,
		StorageProvider:          warehouseStorageProviderFromString(st.StorageProvider),
		CredentialDelegationMode: warehouseCredModeFromString(st.CredentialDelegationMode),
		AssumeRoleArn:            st.AssumeRoleARN,
	}
}

func warehouseCredModeFromString(m string) warehousev1.CredentialDelegationMode {
	switch m {
	case "vended":
		return warehousev1.CredentialDelegationMode_CREDENTIAL_DELEGATION_MODE_VENDED
	case "remote-signing":
		return warehousev1.CredentialDelegationMode_CREDENTIAL_DELEGATION_MODE_REMOTE_SIGNING
	case "none":
		return warehousev1.CredentialDelegationMode_CREDENTIAL_DELEGATION_MODE_NONE
	}
	return warehousev1.CredentialDelegationMode_CREDENTIAL_DELEGATION_MODE_UNSPECIFIED
}

func warehouseStorageProviderFromString(p string) warehousev1.StorageProvider {
	switch p {
	case "aws":
		return warehousev1.StorageProvider_STORAGE_PROVIDER_AWS
	case "cloudflare-r2":
		return warehousev1.StorageProvider_STORAGE_PROVIDER_CLOUDFLARE_R2
	case "s3-compat":
		return warehousev1.StorageProvider_STORAGE_PROVIDER_S3_COMPAT
	}
	return warehousev1.StorageProvider_STORAGE_PROVIDER_UNSPECIFIED
}

// warehouseS3ToCore converts the warehouse proto's S3Config (a wire-compatible
// mirror of provisioning.v1.S3Config) to the core type.
func warehouseS3ToCore(s *warehousev1.S3Config) core.S3Config {
	return core.S3Config{
		Bucket:                   s.Bucket,
		KeyPrefix:                s.KeyPrefix,
		Endpoint:                 s.Endpoint,
		Region:                   s.Region,
		AccessKeyID:              s.AccessKeyId,
		SecretAccessKey:          s.SecretAccessKey,
		PathStyleAccess:          s.PathStyleAccess,
		STSEnabled:               s.StsEnabled,
		RemoteSigningEnabled:     s.RemoteSigningEnabled,
		CloudflareAPIToken:       s.CloudflareApiToken,
		CloudflareAccountID:      s.CloudflareAccountId,
		CredentialDelegationMode: warehouseCredModeToString(s.CredentialDelegationMode),
		StorageProvider:          warehouseStorageProviderToString(s.StorageProvider),
		AssumeRoleARN:            s.AssumeRoleArn,
		StorageMode:              core.StorageMode(s.StorageMode),
	}
}

func warehouseCredModeToString(m warehousev1.CredentialDelegationMode) string {
	switch m {
	case warehousev1.CredentialDelegationMode_CREDENTIAL_DELEGATION_MODE_VENDED:
		return "vended"
	case warehousev1.CredentialDelegationMode_CREDENTIAL_DELEGATION_MODE_REMOTE_SIGNING:
		return "remote-signing"
	case warehousev1.CredentialDelegationMode_CREDENTIAL_DELEGATION_MODE_NONE:
		return "none"
	default:
		return ""
	}
}

func warehouseStorageProviderToString(p warehousev1.StorageProvider) string {
	switch p {
	case warehousev1.StorageProvider_STORAGE_PROVIDER_AWS:
		return "aws"
	case warehousev1.StorageProvider_STORAGE_PROVIDER_CLOUDFLARE_R2:
		return "cloudflare-r2"
	case warehousev1.StorageProvider_STORAGE_PROVIDER_S3_COMPAT:
		return "s3-compat"
	default:
		return ""
	}
}
