package server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	"github.com/fairtier/workspace-api/core"
	transformationv1 "github.com/fairtier/workspace-api/proto/transformation/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// TransformationServer implements the ConnectRPC TransformationService
// handler (git-backed dbt transformations).
//
// User-facing RPCs require JWT auth (via auth interceptor on the mux).
// Worker-facing RPCs (GetTransformationConfigs, ReportTransformationRun) are
// called by the dlt-worker on the internal mux with a tenant-bound Casdoor
// service token, same as the pipeline RPCs — and, same as those, they serve
// only from a NewInternalTransformationServer instance (see workerAuth).
type TransformationServer struct {
	Service *workspace.TransformationService
	// Fingerprints fingerprints the stored git credentials a read shows;
	// nil shows none.
	Fingerprints *workspace.SecretFingerprints

	worker workerAuth
}

// NewInternalTransformationServer builds the worker-facing
// TransformationServer for the internal mux.
func NewInternalTransformationServer(svc *workspace.TransformationService) *TransformationServer {
	return &TransformationServer{Service: svc, worker: newWorkerAuth()}
}

// --- User-facing RPCs ---

func (s *TransformationServer) CreateTransformation(ctx context.Context, req *connect.Request[transformationv1.CreateTransformationRequest]) (*connect.Response[transformationv1.CreateTransformationResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	// The display name: display_name, else name (clients older than
	// display_name and slug), else the slug.
	displayName := cmp.Or(req.Msg.DisplayName, req.Msg.Name)
	if displayName == "" && req.Msg.Slug == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("display_name or slug is required"))
	}
	if req.Msg.TriggerAfterPipelineId != "" {
		if _, err := uuid.Parse(req.Msg.TriggerAfterPipelineId); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("trigger_after_pipeline_id: %w", err))
		}
	}

	t := &workspace.Transformation{
		Name:                     req.Msg.Slug,
		DisplayName:              displayName,
		TriggerAfterPipelineName: req.Msg.TriggerAfterPipelineSlug,
		RepoURL:                  req.Msg.RepoUrl,
		RepoRef:                  req.Msg.RepoRef,
		GitCredentials:           jsonOrEmpty(req.Msg.GitCredentials),
		Schedule:                 req.Msg.Schedule,
		TriggerAfterPipelineID:   workspace.PipelineID(req.Msg.TriggerAfterPipelineId),
		DBTSelector:              req.Msg.DbtSelector,
		Schemas:                  req.Msg.Schemas,
		CreateDisabled:           createDisabled(req.Msg.Enabled),
	}

	result, err := s.Service.CreateTransformation(ctx, callerID, t)
	if err != nil {
		return nil, domainError(err)
	}

	return connect.NewResponse(&transformationv1.CreateTransformationResponse{
		Transformation: s.detailToPB(result),
	}), nil
}

func (s *TransformationServer) ListTransformations(ctx context.Context, _ *connect.Request[transformationv1.ListTransformationsRequest]) (*connect.Response[transformationv1.ListTransformationsResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	transformations, err := s.Service.ListTransformations(ctx, callerID)
	if err != nil {
		return nil, domainError(err)
	}

	out := make([]*transformationv1.Transformation, 0, len(transformations))
	for _, t := range transformations {
		out = append(out, transformationToPB(&t))
	}

	return connect.NewResponse(&transformationv1.ListTransformationsResponse{
		Transformations: out,
	}), nil
}

func (s *TransformationServer) GetTransformation(ctx context.Context, req *connect.Request[transformationv1.GetTransformationRequest]) (*connect.Response[transformationv1.GetTransformationResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	if (req.Msg.Id == "") == (req.Msg.Slug == "") {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("exactly one of id and slug is required"))
	}

	var t *workspace.Transformation
	var runs []workspace.TransformationRun
	var err error
	if req.Msg.Slug != "" {
		t, runs, err = s.Service.GetTransformationByName(ctx, callerID, req.Msg.Slug)
	} else {
		t, runs, err = s.Service.GetTransformation(ctx, callerID, workspace.TransformationID(req.Msg.Id))
	}
	if err != nil {
		return nil, domainError(err)
	}

	runsPB := make([]*transformationv1.TransformationRun, 0, len(runs))
	for _, r := range runs {
		runsPB = append(runsPB, transformationRunToPB(&r))
	}

	return connect.NewResponse(&transformationv1.GetTransformationResponse{
		Transformation: s.detailToPB(t),
		RecentRuns:     runsPB,
	}), nil
}

func (s *TransformationServer) UpdateTransformation(ctx context.Context, req *connect.Request[transformationv1.UpdateTransformationRequest]) (*connect.Response[transformationv1.UpdateTransformationResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	if req.Msg.Id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id is required"))
	}
	if req.Msg.TriggerAfterPipelineId != "" {
		if _, err := uuid.Parse(req.Msg.TriggerAfterPipelineId); err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("trigger_after_pipeline_id: %w", err))
		}
	}

	pre, err := requiredVersion(req.Msg.ExpectedVersion)
	if err != nil {
		return nil, err
	}
	t := &workspace.Transformation{
		ID:        workspace.TransformationID(req.Msg.Id),
		IfVersion: pre,
		// display_name renames; name is what a client older than it sends.
		Name:                     req.Msg.Slug,
		DisplayName:              cmp.Or(req.Msg.DisplayName, req.Msg.Name),
		TriggerAfterPipelineName: req.Msg.TriggerAfterPipelineSlug,
		RepoURL:                  req.Msg.RepoUrl,
		RepoRef:                  req.Msg.RepoRef,
		GitCredentials:           jsonOrEmpty(req.Msg.GitCredentials),
		Schedule:                 req.Msg.Schedule,
		TriggerAfterPipelineID:   workspace.PipelineID(req.Msg.TriggerAfterPipelineId),
		DBTSelector:              req.Msg.DbtSelector,
		Enabled:                  req.Msg.Enabled,
		// Not sent: keep. A client from before the field can't clear it.
		KeepSchemas:         req.Msg.Schemas == nil,
		Schemas:             req.Msg.Schemas.GetNames(),
		ClearGitCredentials: req.Msg.ClearGitCredentials,
	}

	result, err := s.Service.UpdateTransformation(ctx, callerID, t)
	if err != nil {
		return nil, domainError(err)
	}

	return connect.NewResponse(&transformationv1.UpdateTransformationResponse{
		Transformation: s.detailToPB(result),
	}), nil
}

// SetTransformationEnabled turns a transformation on or off, and nothing
// else (workspace.TransformationService.SetTransformationEnabled).
func (s *TransformationServer) SetTransformationEnabled(ctx context.Context, req *connect.Request[transformationv1.SetTransformationEnabledRequest]) (*connect.Response[transformationv1.SetTransformationEnabledResponse], error) {
	callerID, err := requireCaller(ctx)
	if err != nil {
		return nil, err
	}
	if err := requireID(req.Msg.Id); err != nil {
		return nil, err
	}
	pre, err := requiredVersion(req.Msg.ExpectedVersion)
	if err != nil {
		return nil, err
	}
	result, err := s.Service.SetTransformationEnabled(ctx, callerID, workspace.TransformationID(req.Msg.Id), req.Msg.Enabled, pre)
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&transformationv1.SetTransformationEnabledResponse{Transformation: s.detailToPB(result)}), nil
}

func (s *TransformationServer) DeleteTransformation(ctx context.Context, req *connect.Request[transformationv1.DeleteTransformationRequest]) (*connect.Response[transformationv1.DeleteTransformationResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	if req.Msg.Id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id is required"))
	}

	pre, err := requiredVersion(req.Msg.ExpectedVersion)
	if err != nil {
		return nil, err
	}
	if err := s.Service.DeleteTransformation(ctx, callerID, workspace.TransformationID(req.Msg.Id), pre); err != nil {
		return nil, domainError(err)
	}

	return connect.NewResponse(&transformationv1.DeleteTransformationResponse{}), nil
}

// ListTransformationDependants answers what a DeleteTransformation would be
// refused for.
func (s *TransformationServer) ListTransformationDependants(ctx context.Context, req *connect.Request[transformationv1.ListTransformationDependantsRequest]) (*connect.Response[transformationv1.ListTransformationDependantsResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	if req.Msg.Id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id is required"))
	}
	deps, err := s.Service.TransformationDependants(ctx, callerID, workspace.TransformationID(req.Msg.Id))
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&transformationv1.ListTransformationDependantsResponse{Dependants: dependantsToPB(deps)}), nil
}

func (s *TransformationServer) GetTransformationRun(ctx context.Context, req *connect.Request[transformationv1.GetTransformationRunRequest]) (*connect.Response[transformationv1.GetTransformationRunResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	if req.Msg.Id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id is required"))
	}
	run, err := s.Service.GetTransformationRun(ctx, callerID, req.Msg.Id)
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&transformationv1.GetTransformationRunResponse{Run: transformationRunToPB(run)}), nil
}

func (s *TransformationServer) TriggerTransformation(ctx context.Context, req *connect.Request[transformationv1.TriggerTransformationRequest]) (*connect.Response[transformationv1.TriggerTransformationResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	if req.Msg.Id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id is required"))
	}

	run, err := s.Service.TriggerTransformation(ctx, callerID, workspace.TransformationID(req.Msg.Id))
	if err != nil {
		return nil, domainError(err)
	}

	return connect.NewResponse(&transformationv1.TriggerTransformationResponse{
		Run: transformationRunToPB(run),
	}), nil
}

// --- Worker-facing RPCs (tenant-bound service auth, internal mux only) ---

func (s *TransformationServer) GetTransformationConfigs(ctx context.Context, req *connect.Request[transformationv1.GetTransformationConfigsRequest]) (*connect.Response[transformationv1.GetTransformationConfigsResponse], error) {
	if req.Msg.CustomerSlug == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("customer_slug is required"))
	}
	callerSlug, err := s.worker.callerSlug(ctx)
	if err != nil {
		return nil, err
	}
	if callerSlug != req.Msg.CustomerSlug {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("token tenant does not match customer_slug"))
	}

	transformations, err := s.Service.GetEnabledTransformations(ctx, req.Msg.CustomerSlug)
	if err != nil {
		return nil, domainError(err)
	}

	out := make([]*transformationv1.TransformationConfigItem, 0, len(transformations))
	for _, t := range transformations {
		var lastRunAt string
		if t.LastRunAt != nil {
			lastRunAt = t.LastRunAt.UTC().Format(time.RFC3339)
		}
		out = append(out, &transformationv1.TransformationConfigItem{
			Id:                       string(t.ID),
			Name:                     t.DisplayName,
			Slug:                     t.Name,
			RepoUrl:                  t.RepoURL,
			RepoRef:                  t.RepoRef,
			GitCredentials:           string(t.GitCredentials),
			Schedule:                 t.Schedule,
			TriggerAfterPipelineId:   string(t.TriggerAfterPipelineID),
			TriggerAfterPipelineSlug: t.TriggerAfterPipelineName,
			DbtSelector:              t.DBTSelector,
			Enabled:                  t.Enabled,
			TriggerNow:               t.TriggerNow,
			PendingRunId:             t.PendingRunID,
			LastRunAt:                lastRunAt,
		})
	}

	return connect.NewResponse(&transformationv1.GetTransformationConfigsResponse{
		Transformations: out,
	}), nil
}

func (s *TransformationServer) ReportTransformationRun(ctx context.Context, req *connect.Request[transformationv1.ReportTransformationRunRequest]) (*connect.Response[transformationv1.ReportTransformationRunResponse], error) {
	callerSlug, err := s.worker.callerSlug(ctx)
	if err != nil {
		return nil, err
	}
	if req.Msg.TransformationId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("transformation_id is required"))
	}
	transformationUUID, err := uuid.Parse(req.Msg.TransformationId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("transformation_id: %w", err))
	}
	if req.Msg.Status == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("status is required"))
	}
	var runID string
	if req.Msg.RunId != "" {
		parsed, err := uuid.Parse(req.Msg.RunId)
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("run_id: %w", err))
		}
		runID = parsed.String()
	}

	startedAt, err := parseTimePtr(req.Msg.StartedAt)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	completedAt, err := parseTimePtr(req.Msg.CompletedAt)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}

	run := &workspace.TransformationRun{
		ID:               runID,
		TransformationID: workspace.TransformationID(transformationUUID.String()),
		Status:           req.Msg.Status,
		StartedAt:        startedAt,
		CompletedAt:      completedAt,
		CommitSHA:        req.Msg.CommitSha,
		ModelsTotal:      req.Msg.ModelsTotal,
		ModelsFailed:     req.Msg.ModelsFailed,
		TestsTotal:       req.Msg.TestsTotal,
		TestsFailed:      req.Msg.TestsFailed,
		ModelResults:     jsonArrayOrEmptyPB(req.Msg.ModelResults),
		ErrorMessage:     req.Msg.ErrorMessage,
	}

	if err := s.Service.ReportTransformationRun(ctx, callerSlug, run); err != nil {
		return nil, domainError(err)
	}

	return connect.NewResponse(&transformationv1.ReportTransformationRunResponse{}), nil
}

// --- Helpers ---

func transformationToPB(t *workspace.Transformation) *transformationv1.Transformation {
	pb := &transformationv1.Transformation{
		Id:                       string(t.ID),
		CustomerSlug:             t.CustomerSlug,
		Name:                     t.DisplayName,
		DisplayName:              t.DisplayName,
		Slug:                     t.Name,
		TriggerAfterPipelineSlug: t.TriggerAfterPipelineName,
		RefusedBlobSha:           t.RepoFile.RefusedBlobSHA,
		DeletionPending:          t.RepoFile.DeletionPending,
		DeletionRefused:          t.RepoFile.DeletionRefused,
		RepoUrl:                  t.RepoURL,
		RepoRef:                  t.RepoRef,
		Schedule:                 t.Schedule,
		TriggerAfterPipelineId:   string(t.TriggerAfterPipelineID),
		DbtSelector:              t.DBTSelector,
		Enabled:                  t.Enabled,
		CreatedAt:                t.CreatedAt.UTC().Format(time.RFC3339),
		UpdatedAt:                t.UpdatedAt.UTC().Format(time.RFC3339),
		LastRunStatus:            t.LastRunStatus,
		Schemas:                  t.Schemas,
		Version:                  versionToPB(t.Version),
	}
	if t.LastRunTime != nil {
		pb.LastRunAt = t.LastRunTime.UTC().Format(time.RFC3339)
	}
	return pb
}

// detailToPB is transformationToPB for a transformation read with its git
// credentials (a Get, a save's answer); a list reads none and leaves what
// they tell unset.
func (s *TransformationServer) detailToPB(t *workspace.Transformation) *transformationv1.Transformation {
	pb := transformationToPB(t)
	pb.HasGitCredentials = !workspace.IsEmptySecret(t.GitCredentials)
	pb.GitCredentialsFingerprint = s.Fingerprints.Of("transformation", "git_credentials", t.GitCredentials)
	return pb
}

func transformationRunToPB(r *workspace.TransformationRun) *transformationv1.TransformationRun {
	pb := &transformationv1.TransformationRun{
		Id:               r.ID,
		TransformationId: string(r.TransformationID),
		Status:           r.Status,
		CommitSha:        r.CommitSHA,
		ModelsTotal:      r.ModelsTotal,
		ModelsFailed:     r.ModelsFailed,
		TestsTotal:       r.TestsTotal,
		TestsFailed:      r.TestsFailed,
		ModelResults:     string(r.ModelResults),
		ErrorMessage:     r.ErrorMessage,
		CreatedAt:        r.CreatedAt.UTC().Format(time.RFC3339),
	}
	if r.StartedAt != nil {
		pb.StartedAt = r.StartedAt.UTC().Format(time.RFC3339)
	}
	if r.CompletedAt != nil {
		pb.CompletedAt = r.CompletedAt.UTC().Format(time.RFC3339)
	}
	return pb
}

// jsonArrayOrEmptyPB returns the raw JSON bytes from a string, defaulting to "[]".
func jsonArrayOrEmptyPB(s string) []byte {
	if s == "" {
		return []byte("[]")
	}
	return []byte(s)
}
