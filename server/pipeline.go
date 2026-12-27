package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	"github.com/fairtier/workspace-api/core"
	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// PipelineServer implements the ConnectRPC PipelineService handler.
//
// User-facing RPCs require JWT auth (via auth interceptor on the mux).
// Worker-facing RPCs (GetPipelineConfigs, ReportPipelineRun) are called by the
// dlt-worker on the internal mux with a tenant-bound Casdoor service token
// (see core.NewInternalAuthInterceptor); the handlers bind the token's tenant to
// the requested customer. A PipelineServer built with a plain struct literal
// serves the user-facing half only — use NewInternalPipelineServer for the
// internal mux (see workerAuth).
type PipelineServer struct {
	Service *workspace.PipelineService
	// Fingerprints fingerprints the stored credentials a read shows; nil
	// shows none.
	Fingerprints *workspace.SecretFingerprints
	// FileDrop backs the file_upload RPCs (ListUploadedFiles,
	// DeleteUploadedFile). Nil returns UNIMPLEMENTED, keeping the internal
	// mux (which never serves these) honest.
	FileDrop *workspace.FileDropService
	// SourceTests backs the "Test connection" RPCs on both muxes: the Console
	// queues a test, the worker claims and reports it. Nil returns
	// UNIMPLEMENTED, which is what a deployment without the store should say.
	SourceTests *workspace.SourceTestService

	worker workerAuth
}

// NewInternalPipelineServer builds the worker-facing PipelineServer for the
// internal mux. No FileDrop: the worker polls configs, reports runs, and
// claims source tests.
func NewInternalPipelineServer(svc *workspace.PipelineService, tests *workspace.SourceTestService) *PipelineServer {
	return &PipelineServer{Service: svc, SourceTests: tests, worker: newWorkerAuth()}
}

// createDisabled reads a create request's optional enabled: only an explicit
// false creates the resource disabled; absent means enabled.
func createDisabled(enabled *bool) bool { return enabled != nil && !*enabled }

// --- User-facing RPCs ---

func (s *PipelineServer) CreatePipeline(ctx context.Context, req *connect.Request[pipelinev1.CreatePipelineRequest]) (*connect.Response[pipelinev1.CreatePipelineResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	// The display name: display_name, else name (clients older than
	// display_name and slug), else the slug.
	displayName := req.Msg.DisplayName
	if displayName == "" {
		displayName = req.Msg.Name
	}
	if displayName == "" && req.Msg.Slug == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("display_name or slug is required"))
	}
	if req.Msg.SourceType == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("source_type is required"))
	}
	if req.Msg.DatasetName == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("dataset_name is required"))
	}

	p := &workspace.Pipeline{
		Name:              req.Msg.Slug,
		DisplayName:       displayName,
		SourceType:        req.Msg.SourceType,
		SourceConfig:      jsonOrEmpty(req.Msg.SourceConfig),
		SourceCredentials: jsonOrEmpty(req.Msg.SourceCredentials),
		DatasetName:       req.Msg.DatasetName,
		Schedule:          req.Msg.Schedule,
		WriteDisposition:  req.Msg.WriteDisposition,
		MergeStrategy:     req.Msg.MergeStrategy,
		AttachConnection:  req.Msg.ConnectionSlug,
		CreateDisabled:    createDisabled(req.Msg.Enabled),
	}

	result, err := s.Service.CreatePipeline(ctx, callerID, p)
	if err != nil {
		return nil, domainError(err)
	}

	return connect.NewResponse(&pipelinev1.CreatePipelineResponse{
		Pipeline: s.detailToPB(result),
	}), nil
}

func (s *PipelineServer) ListPipelines(ctx context.Context, req *connect.Request[pipelinev1.ListPipelinesRequest]) (*connect.Response[pipelinev1.ListPipelinesResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	list := s.Service.ListPipelines
	if req.Msg.Archived {
		list = s.Service.ListArchivedPipelines
	}
	pipelines, err := list(ctx, callerID)
	if err != nil {
		return nil, domainError(err)
	}

	out := make([]*pipelinev1.Pipeline, 0, len(pipelines))
	for _, p := range pipelines {
		out = append(out, pipelineToPB(&p))
	}

	return connect.NewResponse(&pipelinev1.ListPipelinesResponse{
		Pipelines: out,
	}), nil
}

func (s *PipelineServer) GetPipeline(ctx context.Context, req *connect.Request[pipelinev1.GetPipelineRequest]) (*connect.Response[pipelinev1.GetPipelineResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	if (req.Msg.Id == "") == (req.Msg.Slug == "") {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("exactly one of id and slug is required"))
	}

	var pipeline *workspace.Pipeline
	var runs []workspace.PipelineRun
	var err error
	if req.Msg.Slug != "" {
		pipeline, runs, err = s.Service.GetPipelineByName(ctx, callerID, req.Msg.Slug)
	} else {
		pipeline, runs, err = s.Service.GetPipeline(ctx, callerID, workspace.PipelineID(req.Msg.Id))
	}
	if err != nil {
		return nil, domainError(err)
	}

	runsPB := make([]*pipelinev1.PipelineRun, 0, len(runs))
	for _, r := range runs {
		runsPB = append(runsPB, pipelineRunToPB(&r))
	}

	// The connection reference and the has-credentials flag are detail-view
	// only: the list path never selects credentials, so deriving them there
	// would silently report "no connection" for every pipeline.
	return connect.NewResponse(&pipelinev1.GetPipelineResponse{
		Pipeline:       s.detailToPB(pipeline),
		RecentRuns:     runsPB,
		ConnectionId:   pipeline.ConnectionID,
		HasCredentials: pipeline.HasCredentials(),
	}), nil
}

func (s *PipelineServer) UpdatePipeline(ctx context.Context, req *connect.Request[pipelinev1.UpdatePipelineRequest]) (*connect.Response[pipelinev1.UpdatePipelineResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	if req.Msg.Id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id is required"))
	}

	// display_name renames; name is what a client older than it sends.
	displayName := req.Msg.DisplayName
	if displayName == "" {
		displayName = req.Msg.Name
	}
	pre, err := requiredVersion(req.Msg.ExpectedVersion)
	if err != nil {
		return nil, err
	}
	p := &workspace.Pipeline{
		ID:                workspace.PipelineID(req.Msg.Id),
		IfVersion:         pre,
		Name:              req.Msg.Slug,
		DisplayName:       displayName,
		SourceType:        req.Msg.SourceType,
		SourceConfig:      jsonOrEmpty(req.Msg.SourceConfig),
		SourceCredentials: jsonOrEmpty(req.Msg.SourceCredentials),
		DatasetName:       req.Msg.DatasetName,
		Schedule:          req.Msg.Schedule,
		WriteDisposition:  req.Msg.WriteDisposition,
		MergeStrategy:     req.Msg.MergeStrategy,
		Enabled:           req.Msg.Enabled,
		AttachConnection:  req.Msg.ConnectionSlug,
	}

	var opts []workspace.UpdateOption
	if req.Msg.ClearCredentials {
		opts = append(opts, workspace.ClearCredentials())
	}

	result, err := s.Service.UpdatePipeline(ctx, callerID, p, opts...)
	if err != nil {
		return nil, domainError(err)
	}

	return connect.NewResponse(&pipelinev1.UpdatePipelineResponse{
		Pipeline: s.detailToPB(result),
	}), nil
}

// SetPipelineEnabled turns a pipeline on or off, and nothing else
// (workspace.PipelineService.SetPipelineEnabled).
func (s *PipelineServer) SetPipelineEnabled(ctx context.Context, req *connect.Request[pipelinev1.SetPipelineEnabledRequest]) (*connect.Response[pipelinev1.SetPipelineEnabledResponse], error) {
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
	result, err := s.Service.SetPipelineEnabled(ctx, callerID, workspace.PipelineID(req.Msg.Id), req.Msg.Enabled, pre)
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&pipelinev1.SetPipelineEnabledResponse{Pipeline: s.detailToPB(result)}), nil
}

func (s *PipelineServer) DeletePipeline(ctx context.Context, req *connect.Request[pipelinev1.DeletePipelineRequest]) (*connect.Response[pipelinev1.DeletePipelineResponse], error) {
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
	if err := s.Service.DeletePipeline(ctx, callerID, workspace.PipelineID(req.Msg.Id), pre); err != nil {
		return nil, domainError(err)
	}

	return connect.NewResponse(&pipelinev1.DeletePipelineResponse{}), nil
}

// ListPipelineDependants answers what a DeletePipeline would be refused for.
func (s *PipelineServer) ListPipelineDependants(ctx context.Context, req *connect.Request[pipelinev1.ListPipelineDependantsRequest]) (*connect.Response[pipelinev1.ListPipelineDependantsResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	if req.Msg.Id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id is required"))
	}
	deps, err := s.Service.PipelineDependants(ctx, callerID, workspace.PipelineID(req.Msg.Id))
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&pipelinev1.ListPipelineDependantsResponse{Dependants: dependantsToPB(deps)}), nil
}

// PurgePipeline is a person's act: an access token is refused here as well
// as by the interceptor (accessTokenRefused).
func (s *PipelineServer) PurgePipeline(ctx context.Context, req *connect.Request[pipelinev1.PurgePipelineRequest]) (*connect.Response[pipelinev1.PurgePipelineResponse], error) {
	if err := refuseAccessToken(ctx, req.Header()); err != nil {
		return nil, err
	}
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
	if err := s.Service.PurgePipeline(ctx, callerID, workspace.PipelineID(req.Msg.Id), pre); err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&pipelinev1.PurgePipelineResponse{}), nil
}

func (s *PipelineServer) GetPipelineRun(ctx context.Context, req *connect.Request[pipelinev1.GetPipelineRunRequest]) (*connect.Response[pipelinev1.GetPipelineRunResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	if req.Msg.Id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id is required"))
	}
	run, err := s.Service.GetPipelineRun(ctx, callerID, req.Msg.Id)
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&pipelinev1.GetPipelineRunResponse{Run: pipelineRunToPB(run)}), nil
}

func (s *PipelineServer) TriggerPipeline(ctx context.Context, req *connect.Request[pipelinev1.TriggerPipelineRequest]) (*connect.Response[pipelinev1.TriggerPipelineResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}

	if req.Msg.Id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id is required"))
	}

	run, err := s.Service.TriggerPipeline(ctx, callerID, workspace.PipelineID(req.Msg.Id))
	if err != nil {
		return nil, domainError(err)
	}

	return connect.NewResponse(&pipelinev1.TriggerPipelineResponse{
		Run: pipelineRunToPB(run),
	}), nil
}

// ListPipelineVersions returns the pipeline's rendered-file history from the
// box repo (git-centric gaps #2).
func (s *PipelineServer) ListPipelineVersions(ctx context.Context, req *connect.Request[pipelinev1.ListPipelineVersionsRequest]) (*connect.Response[pipelinev1.ListPipelineVersionsResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	if req.Msg.PipelineId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("pipeline_id is required"))
	}

	versions, err := s.Service.ListPipelineVersions(ctx, callerID, workspace.PipelineID(req.Msg.PipelineId))
	if err != nil {
		return nil, domainError(err)
	}
	out := make([]*pipelinev1.PipelineVersion, 0, len(versions))
	for _, v := range versions {
		out = append(out, &pipelinev1.PipelineVersion{
			Sha:         v.SHA,
			Message:     v.Message,
			AuthorName:  v.AuthorName,
			AuthorEmail: v.AuthorEmail,
			Date:        v.Date,
		})
	}
	return connect.NewResponse(&pipelinev1.ListPipelineVersionsResponse{Versions: out}), nil
}

// RestorePipelineVersion applies a historical definition through the normal
// update path.
func (s *PipelineServer) RestorePipelineVersion(ctx context.Context, req *connect.Request[pipelinev1.RestorePipelineVersionRequest]) (*connect.Response[pipelinev1.RestorePipelineVersionResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	if req.Msg.PipelineId == "" || req.Msg.Sha == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("pipeline_id and sha are required"))
	}

	pre, err := requiredVersion(req.Msg.ExpectedVersion)
	if err != nil {
		return nil, err
	}
	restored, err := s.Service.RestorePipelineVersion(ctx, callerID, workspace.PipelineID(req.Msg.PipelineId), req.Msg.Sha, pre)
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&pipelinev1.RestorePipelineVersionResponse{
		Pipeline: s.detailToPB(restored),
	}), nil
}

// --- File drop RPCs (user-facing) ---

func (s *PipelineServer) ListUploadedFiles(ctx context.Context, req *connect.Request[pipelinev1.ListUploadedFilesRequest]) (*connect.Response[pipelinev1.ListUploadedFilesResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	if s.FileDrop == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("file drop is not available on this endpoint"))
	}
	if req.Msg.PipelineId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("pipeline_id is required"))
	}

	files, err := s.FileDrop.List(ctx, callerID, workspace.PipelineID(req.Msg.PipelineId))
	if err != nil {
		return nil, domainError(err)
	}

	out := make([]*pipelinev1.UploadedFile, 0, len(files))
	for _, f := range files {
		out = append(out, &pipelinev1.UploadedFile{
			Name:       f.Name,
			File:       f.File,
			SizeBytes:  f.SizeBytes,
			UploadedAt: f.UploadedAt,
			Missing:    f.Missing,
		})
	}
	return connect.NewResponse(&pipelinev1.ListUploadedFilesResponse{Files: out}), nil
}

func (s *PipelineServer) DeleteUploadedFile(ctx context.Context, req *connect.Request[pipelinev1.DeleteUploadedFileRequest]) (*connect.Response[pipelinev1.DeleteUploadedFileResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	if s.FileDrop == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("file drop is not available on this endpoint"))
	}
	if req.Msg.PipelineId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("pipeline_id is required"))
	}
	if req.Msg.File == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("file is required"))
	}

	if err := s.FileDrop.Delete(ctx, callerID, workspace.PipelineID(req.Msg.PipelineId), req.Msg.File); err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&pipelinev1.DeleteUploadedFileResponse{}), nil
}

// --- Source tests ---

// sourceTestProto is the wire projection. Config and credentials never appear
// in it: what a caller sent in does not come back out, and the worker's copy
// travels on the internal mux only.
func sourceTestProto(t *workspace.SourceTest) *pipelinev1.SourceTest {
	var completedAt string
	if t.CompletedAt != nil {
		completedAt = t.CompletedAt.UTC().Format(time.RFC3339)
	}
	return &pipelinev1.SourceTest{
		Id:          t.ID,
		Status:      t.Status,
		Message:     t.Message,
		Details:     t.Details,
		CreatedAt:   t.CreatedAt.UTC().Format(time.RFC3339),
		CompletedAt: completedAt,
	}
}

func (s *PipelineServer) TestSourceConnection(ctx context.Context, req *connect.Request[pipelinev1.TestSourceConnectionRequest]) (*connect.Response[pipelinev1.TestSourceConnectionResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	if s.SourceTests == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("source tests are not available on this endpoint"))
	}
	if req.Msg.SourceType == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("source_type is required"))
	}

	// The edit form's "leave empty to keep": credentials are write-only, so a
	// test of an existing pipeline names it, and the service fills in (for
	// rest_api: merges in) the stored credentials rather than asking the user
	// to retype a password to test it.
	test, err := s.SourceTests.StartSourceTest(ctx, callerID, &workspace.SourceTest{
		SourceType:        req.Msg.SourceType,
		SourceConfig:      json.RawMessage(req.Msg.SourceConfig),
		SourceCredentials: json.RawMessage(req.Msg.SourceCredentials),
		PipelineID:        workspace.PipelineID(req.Msg.PipelineId),
	})
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&pipelinev1.TestSourceConnectionResponse{Test: sourceTestProto(test)}), nil
}

func (s *PipelineServer) GetSourceTest(ctx context.Context, req *connect.Request[pipelinev1.GetSourceTestRequest]) (*connect.Response[pipelinev1.GetSourceTestResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	if s.SourceTests == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("source tests are not available on this endpoint"))
	}
	if req.Msg.Id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id is required"))
	}
	test, err := s.SourceTests.GetSourceTest(ctx, callerID, req.Msg.Id)
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&pipelinev1.GetSourceTestResponse{Test: sourceTestProto(test)}), nil
}

// --- Worker-facing RPCs (tenant-bound service auth, internal mux only) ---

func (s *PipelineServer) GetPendingSourceTests(ctx context.Context, req *connect.Request[pipelinev1.GetPendingSourceTestsRequest]) (*connect.Response[pipelinev1.GetPendingSourceTestsResponse], error) {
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
	if s.SourceTests == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("source tests are not available on this endpoint"))
	}

	tests, err := s.SourceTests.ClaimSourceTests(ctx, req.Msg.CustomerSlug)
	if err != nil {
		return nil, domainError(err)
	}
	out := make([]*pipelinev1.PendingSourceTest, 0, len(tests))
	for _, t := range tests {
		out = append(out, &pipelinev1.PendingSourceTest{
			Id:                t.ID,
			SourceType:        t.SourceType,
			SourceConfig:      string(t.SourceConfig),
			SourceCredentials: string(t.SourceCredentials),
		})
	}
	return connect.NewResponse(&pipelinev1.GetPendingSourceTestsResponse{Tests: out}), nil
}

func (s *PipelineServer) ReportSourceTest(ctx context.Context, req *connect.Request[pipelinev1.ReportSourceTestRequest]) (*connect.Response[pipelinev1.ReportSourceTestResponse], error) {
	callerSlug, err := s.worker.callerSlug(ctx)
	if err != nil {
		return nil, err
	}
	if s.SourceTests == nil {
		return nil, connect.NewError(connect.CodeUnimplemented, errors.New("source tests are not available on this endpoint"))
	}
	if req.Msg.Id == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("id is required"))
	}
	if req.Msg.Status == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("status is required"))
	}

	err = s.SourceTests.ReportSourceTest(ctx, callerSlug, req.Msg.Id, req.Msg.Status, req.Msg.Message,
		workspace.SanitizeSourceTestDetails(req.Msg.Details))
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&pipelinev1.ReportSourceTestResponse{}), nil
}

func (s *PipelineServer) GetPipelineConfigs(ctx context.Context, req *connect.Request[pipelinev1.GetPipelineConfigsRequest]) (*connect.Response[pipelinev1.GetPipelineConfigsResponse], error) {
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

	pipelines, err := s.Service.GetEnabledPipelines(ctx, req.Msg.CustomerSlug)
	if err != nil {
		return nil, domainError(err)
	}

	out := make([]*pipelinev1.PipelineConfigItem, 0, len(pipelines))
	for _, p := range pipelines {
		var lastRunAt string
		if p.LastRunAt != nil {
			lastRunAt = p.LastRunAt.UTC().Format(time.RFC3339)
		}
		out = append(out, &pipelinev1.PipelineConfigItem{
			Id:                    string(p.ID),
			PipelineSlug:          p.Name,
			SourceCredentials:     string(p.SourceCredentials),
			TriggerNow:            p.TriggerNow,
			PendingRunId:          p.PendingRunID,
			LastRunAt:             lastRunAt,
			CredentialDestination: string(p.CredentialDestination),
			DltName:               p.DltName,
		})
	}

	return connect.NewResponse(&pipelinev1.GetPipelineConfigsResponse{
		Pipelines: out,
	}), nil
}

// reportedPipelineID is the report's pipeline_id, parsed; empty when the
// report names the pipeline by its dlt_name.
func reportedPipelineID(msg *pipelinev1.ReportPipelineRunRequest) (workspace.PipelineID, error) {
	if msg.PipelineId == "" {
		if msg.DltName == "" {
			// A slug alone is not enough: it may have passed to another
			// pipeline since the run started.
			return "", connect.NewError(connect.CodeInvalidArgument, errors.New("pipeline_id or dlt_name is required"))
		}
		return "", nil
	}
	id, err := uuid.Parse(msg.PipelineId)
	if err != nil {
		return "", connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("pipeline_id: %w", err))
	}
	return workspace.PipelineID(id.String()), nil
}

func (s *PipelineServer) ReportPipelineRun(ctx context.Context, req *connect.Request[pipelinev1.ReportPipelineRunRequest]) (*connect.Response[pipelinev1.ReportPipelineRunResponse], error) {
	callerSlug, err := s.worker.callerSlug(ctx)
	if err != nil {
		return nil, err
	}
	pipelineID, err := reportedPipelineID(req.Msg)
	if err != nil {
		return nil, err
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

	run := &workspace.PipelineRun{
		ID:              runID,
		PipelineID:      pipelineID,
		PipelineDltName: req.Msg.DltName,
		Status:          req.Msg.Status,
		StartedAt:       startedAt,
		CompletedAt:     completedAt,
		RowsLoaded:      req.Msg.RowsLoaded,
		ErrorMessage:    req.Msg.ErrorMessage,
		Warnings:        runWarningsFromPB(req.Msg.Warnings),
	}

	if err := s.Service.ReportPipelineRun(ctx, callerSlug, run); err != nil {
		return nil, domainError(err)
	}

	return connect.NewResponse(&pipelinev1.ReportPipelineRunResponse{}), nil
}

// --- Helpers ---

func pipelineToPB(p *workspace.Pipeline) *pipelinev1.Pipeline {
	pb := &pipelinev1.Pipeline{
		Id:                   string(p.ID),
		CustomerSlug:         p.CustomerSlug,
		Name:                 p.DisplayName,
		DisplayName:          p.DisplayName,
		Slug:                 p.Name,
		SourceType:           p.SourceType,
		SourceConfig:         string(p.SourceConfig),
		DatasetName:          p.DatasetName,
		Schedule:             p.Schedule,
		WriteDisposition:     p.WriteDisposition,
		MergeStrategy:        p.MergeStrategy,
		Enabled:              p.Enabled,
		CreatedAt:            p.CreatedAt.UTC().Format(time.RFC3339),
		UpdatedAt:            p.UpdatedAt.UTC().Format(time.RFC3339),
		LastRunStatus:        p.LastRunStatus,
		LastRunWarnings:      runWarningsToPB(p.LastRunWarnings),
		RefusedBlobSha:       p.RepoFile.RefusedBlobSHA,
		DeletionPending:      p.RepoFile.DeletionPending,
		DeletionRefused:      p.RepoFile.DeletionRefused,
		UnresolvedConnection: p.UnresolvedConnection,
		Version:              versionToPB(p.Version),
		DltName:              p.DltName,
		ConnectionId:         p.ConnectionID,
		ConnectionSlug:       p.ConnectionName,
	}
	if p.LastRunTime != nil {
		pb.LastRunAt = p.LastRunTime.UTC().Format(time.RFC3339)
	}
	if p.ArchivedAt != nil {
		pb.ArchivedAt = p.ArchivedAt.UTC().Format(time.RFC3339)
	}
	return pb
}

// detailToPB is pipelineToPB for a pipeline read with its credentials (a
// Get, a save's answer): with what only they tell, which a list, reading
// none, leaves unset.
func (s *PipelineServer) detailToPB(p *workspace.Pipeline) *pipelinev1.Pipeline {
	pb := pipelineToPB(p)
	pb.HasCredentials = p.HasCredentials()
	pb.SourceCredentialsFingerprint = p.CredentialsFingerprint(s.Fingerprints)
	return pb
}

func pipelineRunToPB(r *workspace.PipelineRun) *pipelinev1.PipelineRun {
	pb := &pipelinev1.PipelineRun{
		Id:           r.ID,
		PipelineId:   string(r.PipelineID),
		Status:       r.Status,
		RowsLoaded:   r.RowsLoaded,
		ErrorMessage: r.ErrorMessage,
		CreatedAt:    r.CreatedAt.UTC().Format(time.RFC3339),
	}
	if r.StartedAt != nil {
		pb.StartedAt = r.StartedAt.UTC().Format(time.RFC3339)
	}
	if r.CompletedAt != nil {
		pb.CompletedAt = r.CompletedAt.UTC().Format(time.RFC3339)
	}
	pb.Warnings = runWarningsToPB(r.Warnings)
	return pb
}

// runWarningsToPB is the wire form of a run's warnings: nil for none.
func runWarningsToPB(in []workspace.RunWarning) []*pipelinev1.RunWarning {
	var out []*pipelinev1.RunWarning
	for _, w := range in {
		out = append(out, &pipelinev1.RunWarning{Code: w.Code, Message: w.Message, Params: w.Params})
	}
	return out
}

func runWarningsFromPB(in []*pipelinev1.RunWarning) []workspace.RunWarning {
	out := make([]workspace.RunWarning, 0, len(in))
	for _, w := range in {
		out = append(out, workspace.RunWarning{Code: w.GetCode(), Message: w.GetMessage(), Params: w.GetParams()})
	}
	return out
}

// jsonOrEmpty returns the raw JSON bytes from a string, defaulting to "{}".
func jsonOrEmpty(s string) json.RawMessage {
	if s == "" {
		return json.RawMessage("{}")
	}
	return json.RawMessage(s)
}

// parseTimePtr parses an RFC 3339 timestamp string, returning nil for empty strings.
// Returns an error for non-empty strings that fail to parse.
func parseTimePtr(s string) (*time.Time, error) {
	if s == "" {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return nil, fmt.Errorf("invalid RFC 3339 timestamp %q: %w", s, err)
	}
	return &t, nil
}
