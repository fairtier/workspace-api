package mcpserver

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"sync"
	"testing"

	"connectrpc.com/connect"
	"github.com/MicahParks/jwkset"
	"github.com/MicahParks/keyfunc/v3"
	"github.com/golang-jwt/jwt/v5"

	"github.com/fairtier/workspace-api/core"
	boxrepov1 "github.com/fairtier/workspace-api/proto/boxrepo/v1"
	connectionv1 "github.com/fairtier/workspace-api/proto/connection/v1"
	dashboardv1 "github.com/fairtier/workspace-api/proto/dashboard/v1"
	notificationv1 "github.com/fairtier/workspace-api/proto/notification/v1"
	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	queryv1 "github.com/fairtier/workspace-api/proto/query/v1"
	transformationv1 "github.com/fairtier/workspace-api/proto/transformation/v1"
	warehousev1 "github.com/fairtier/workspace-api/proto/warehouse/v1"
	workflowv1 "github.com/fairtier/workspace-api/proto/workflow/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// fakeWorkspace stands in for every backend and records what reached it, and
// as whom. Each method insists on a caller in the context, as the real
// handlers do.
type fakeWorkspace struct {
	mu      sync.Mutex
	calls   []string
	callers []core.UserID
	queries []string
	puts    []*boxrepov1.PutFileRequest
	// scopes is the audit event each call ran under (nil: none).
	scopes []*workspace.AuditEvent
	// workflows is the fake's workflow store, keyed by id; updates records
	// every UpdateWorkflow request as received.
	workflows map[string]*workflowv1.Workflow
	updates   []*workflowv1.UpdateWorkflowRequest
	// queryErr, when set, is what ExecuteQuery answers; safety is what
	// SQLSafety reports (zero = the backend reports nothing).
	queryErr error
	safety   SQLSafety
	// changeStatus is what GetChangeStatus answers (nil = LOADED); statuses
	// records every request.
	changeStatus *dashboardv1.GetChangeStatusResponse
	statuses     []*dashboardv1.GetChangeStatusRequest
}

func (f *fakeWorkspace) record(ctx context.Context, call string) error {
	caller := core.UserIDFromContext(ctx)
	if caller == "" {
		return connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call)
	f.callers = append(f.callers, caller)
	f.scopes = append(f.scopes, workspace.AuditScopeFromContext(ctx).Event())
	return nil
}

func (f *fakeWorkspace) called(call string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range f.calls {
		if c == call {
			return true
		}
	}
	return false
}

func (f *fakeWorkspace) backends() Backends {
	return Backends{
		Query: f, Pipelines: f, Transformations: f, Workflows: f, Connections: f, Warehouses: f, Repos: f, Notifications: f, Dashboards: f,
		SQLSafety: func(context.Context) SQLSafety {
			f.mu.Lock()
			defer f.mu.Unlock()
			if f.safety.EnforcedBy == "" {
				return SQLSafety{EnforcedBy: "unknown"}
			}
			return f.safety
		},
	}
}

func (f *fakeWorkspace) ExecuteQuery(ctx context.Context, req *connect.Request[queryv1.ExecuteQueryRequest]) (*connect.Response[queryv1.ExecuteQueryResponse], error) {
	if err := f.record(ctx, "ExecuteQuery"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.queries = append(f.queries, req.Msg.Sql)
	queryErr := f.queryErr
	f.mu.Unlock()
	if queryErr != nil {
		return nil, queryErr
	}
	return connect.NewResponse(&queryv1.ExecuteQueryResponse{
		Columns:  []*queryv1.ColumnInfo{{Name: "n", Type: "BIGINT"}, {Name: "s", Type: "VARCHAR"}},
		Rows:     []string{`[1,"a"]`, `[2,null]`},
		RowCount: 2,
	}), nil
}

func (f *fakeWorkspace) ListTables(ctx context.Context, _ *connect.Request[queryv1.ListTablesRequest]) (*connect.Response[queryv1.ListTablesResponse], error) {
	if err := f.record(ctx, "ListTables"); err != nil {
		return nil, err
	}
	return connect.NewResponse(&queryv1.ListTablesResponse{Tables: []*queryv1.TableRef{{Namespace: "sales", Name: "orders"}}}), nil
}

func (f *fakeWorkspace) DescribeTable(ctx context.Context, _ *connect.Request[queryv1.DescribeTableRequest]) (*connect.Response[queryv1.DescribeTableResponse], error) {
	if err := f.record(ctx, "DescribeTable"); err != nil {
		return nil, err
	}
	return connect.NewResponse(&queryv1.DescribeTableResponse{Columns: []*queryv1.ColumnSchema{{Name: "id", Type: "BIGINT"}}}), nil
}

func (f *fakeWorkspace) ListPipelines(ctx context.Context, _ *connect.Request[pipelinev1.ListPipelinesRequest]) (*connect.Response[pipelinev1.ListPipelinesResponse], error) {
	if err := f.record(ctx, "ListPipelines"); err != nil {
		return nil, err
	}
	return connect.NewResponse(&pipelinev1.ListPipelinesResponse{Pipelines: []*pipelinev1.Pipeline{
		{Id: "p1", Name: "orders", SourceType: "rest_api", DatasetName: "sales", Enabled: true, Schedule: "0 0 * * *", LastRunStatus: "failed", LastRunAt: "2026-01-02T03:04:05Z"},
		{Id: "p2", Name: "customers", SourceType: "sql_database", DatasetName: "crm", Enabled: true, Schedule: "0 * * * *"},
		{
			Id: "p3", Name: "events", SourceType: "rest_api", DatasetName: "web", Enabled: true, LastRunStatus: "success", LastRunAt: "2026-01-02T04:00:00Z",
			LastRunWarnings: eventsWarnings,
		},
	}}), nil
}

func (f *fakeWorkspace) GetPipeline(ctx context.Context, req *connect.Request[pipelinev1.GetPipelineRequest]) (*connect.Response[pipelinev1.GetPipelineResponse], error) {
	if err := f.record(ctx, "GetPipeline"); err != nil {
		return nil, err
	}
	if req.Msg.Id == "p3" {
		return connect.NewResponse(&pipelinev1.GetPipelineResponse{
			Pipeline: &pipelinev1.Pipeline{
				Id: "p3", Name: "events", SourceType: "rest_api", DatasetName: "web", Enabled: true, LastRunStatus: "success",
				SourceConfig: `{}`, LastRunWarnings: eventsWarnings,
			},
			RecentRuns: []*pipelinev1.PipelineRun{{Id: "r3", Status: "success", Warnings: eventsWarnings}},
		}), nil
	}
	if req.Msg.Id != "p1" {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("pipeline not found"))
	}
	return connect.NewResponse(&pipelinev1.GetPipelineResponse{
		Pipeline: &pipelinev1.Pipeline{
			Id: "p1", Name: "orders", DisplayName: "orders", SourceType: "rest_api", DatasetName: "sales", DeletionPending: true, DeletionRefused: true,
			SourceConfig: `{"base_url":"https://user:hunter2@api.example.test","headers":{"Authorization":"Bearer sk-live-123"},"resources":[{"name":"orders","endpoint":"/orders"}]}`,
		},
		RecentRuns: []*pipelinev1.PipelineRun{
			{Id: "r1", Status: "failed", ErrorMessage: "connect postgresql://app:s3cret@db.example.test/x: refused"},
			{Id: "r0", Status: "success", Warnings: []*pipelinev1.RunWarning{{
				Code:    "paginator_fallback",
				Message: "Resource orders loaded a single page from https://app:s3cret@api.example.test/orders",
				Params:  map[string]string{"resource": "orders"},
			}}},
		},
		HasCredentials: true,
	}), nil
}

func (f *fakeWorkspace) TriggerPipeline(ctx context.Context, req *connect.Request[pipelinev1.TriggerPipelineRequest]) (*connect.Response[pipelinev1.TriggerPipelineResponse], error) {
	if err := f.record(ctx, "TriggerPipeline"); err != nil {
		return nil, err
	}
	return connect.NewResponse(&pipelinev1.TriggerPipelineResponse{Run: &pipelinev1.PipelineRun{Id: "r2", PipelineId: req.Msg.Id, Status: "pending"}}), nil
}

func (f *fakeWorkspace) ListPipelineDependants(ctx context.Context, req *connect.Request[pipelinev1.ListPipelineDependantsRequest]) (*connect.Response[pipelinev1.ListPipelineDependantsResponse], error) {
	if err := f.record(ctx, "ListPipelineDependants"); err != nil {
		return nil, err
	}
	if req.Msg.Id != "p1" {
		return connect.NewResponse(&pipelinev1.ListPipelineDependantsResponse{}), nil
	}
	return connect.NewResponse(&pipelinev1.ListPipelineDependantsResponse{Dependants: []*pipelinev1.Dependant{
		{Kind: "transformation", Id: "t1", Slug: "marts", DisplayName: "Sales marts"},
		{Kind: "workflow", Id: "w1", Slug: "nightly", DisplayName: "Nightly load"},
	}}), nil
}

// CreatePipeline and UpdatePipeline only record: the pipeline authoring
// tools are tested against the real handlers (tools_pipelines_test.go).
func (f *fakeWorkspace) CreatePipeline(ctx context.Context, _ *connect.Request[pipelinev1.CreatePipelineRequest]) (*connect.Response[pipelinev1.CreatePipelineResponse], error) {
	if err := f.record(ctx, "CreatePipeline"); err != nil {
		return nil, err
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("fake"))
}

func (f *fakeWorkspace) UpdatePipeline(ctx context.Context, _ *connect.Request[pipelinev1.UpdatePipelineRequest]) (*connect.Response[pipelinev1.UpdatePipelineResponse], error) {
	if err := f.record(ctx, "UpdatePipeline"); err != nil {
		return nil, err
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("fake"))
}

func (f *fakeWorkspace) SetPipelineEnabled(ctx context.Context, _ *connect.Request[pipelinev1.SetPipelineEnabledRequest]) (*connect.Response[pipelinev1.SetPipelineEnabledResponse], error) {
	if err := f.record(ctx, "SetPipelineEnabled"); err != nil {
		return nil, err
	}
	return nil, connect.NewError(connect.CodeUnimplemented, errors.New("fake"))
}

// fakeSecret stands for every credential-like value a connection or
// warehouse carries: list_connections and list_warehouses never show it.
const fakeSecret = "fingerprint-and-email-never-shown"

func (f *fakeWorkspace) ListConnections(ctx context.Context, _ *connect.Request[connectionv1.ListConnectionsRequest]) (*connect.Response[connectionv1.ListConnectionsResponse], error) {
	if err := f.record(ctx, "ListConnections"); err != nil {
		return nil, err
	}
	return connect.NewResponse(&connectionv1.ListConnectionsResponse{Connections: []*connectionv1.Connection{{
		Id: "c1", Type: "google", Name: "Sheets", DisplayName: "Sheets", Slug: "sheets", Status: "active",
		Email: fakeSecret + "@example.com", CreatedAt: "2026-01-02T03:04:05Z", Scopes: []string{"spreadsheets.readonly"},
		Version: "3", CredentialsFingerprint: fakeSecret,
	}, {
		// Unnamed: the display name defaults to the granting email.
		Id: "c2", Type: "google", Name: fakeSecret + "@example.com", DisplayName: fakeSecret + "@example.com", Slug: "finance",
		Status: "active", Email: fakeSecret + "@example.com", Version: "1",
	}}}), nil
}

func (f *fakeWorkspace) ListWarehouses(ctx context.Context, _ *connect.Request[warehousev1.ListWarehousesRequest]) (*connect.Response[warehousev1.ListWarehousesResponse], error) {
	if err := f.record(ctx, "ListWarehouses"); err != nil {
		return nil, err
	}
	return connect.NewResponse(&warehousev1.ListWarehousesResponse{Warehouses: []*warehousev1.Warehouse{{
		Id: "wh1", Name: "lake", Slug: "lake", DisplayName: "Lake", Version: "1", IsDefault: true,
		Storage: &warehousev1.WarehouseStorage{
			Bucket: "ft-lake", StorageProvider: warehousev1.StorageProvider_STORAGE_PROVIDER_CLOUDFLARE_R2,
			AssumeRoleArn: fakeSecret,
		},
		StorageCredentialFingerprint: fakeSecret,
	}}}), nil
}

func (f *fakeWorkspace) ListTransformations(ctx context.Context, _ *connect.Request[transformationv1.ListTransformationsRequest]) (*connect.Response[transformationv1.ListTransformationsResponse], error) {
	if err := f.record(ctx, "ListTransformations"); err != nil {
		return nil, err
	}
	return connect.NewResponse(&transformationv1.ListTransformationsResponse{Transformations: []*transformationv1.Transformation{{Id: "t1", Name: "marts", Enabled: true, LastRunStatus: "success", LastRunAt: "2026-01-02T04:00:00Z"}}}), nil
}

func (f *fakeWorkspace) GetTransformation(ctx context.Context, _ *connect.Request[transformationv1.GetTransformationRequest]) (*connect.Response[transformationv1.GetTransformationResponse], error) {
	if err := f.record(ctx, "GetTransformation"); err != nil {
		return nil, err
	}
	return connect.NewResponse(&transformationv1.GetTransformationResponse{Transformation: &transformationv1.Transformation{Id: "t1", Name: "marts"}}), nil
}

func (f *fakeWorkspace) ListTransformationDependants(ctx context.Context, _ *connect.Request[transformationv1.ListTransformationDependantsRequest]) (*connect.Response[transformationv1.ListTransformationDependantsResponse], error) {
	if err := f.record(ctx, "ListTransformationDependants"); err != nil {
		return nil, err
	}
	return connect.NewResponse(&transformationv1.ListTransformationDependantsResponse{}), nil
}

func (f *fakeWorkspace) TriggerTransformation(ctx context.Context, _ *connect.Request[transformationv1.TriggerTransformationRequest]) (*connect.Response[transformationv1.TriggerTransformationResponse], error) {
	if err := f.record(ctx, "TriggerTransformation"); err != nil {
		return nil, err
	}
	return connect.NewResponse(&transformationv1.TriggerTransformationResponse{Run: &transformationv1.TransformationRun{Id: "tr1", Status: "pending"}}), nil
}

func (f *fakeWorkspace) ListFiles(ctx context.Context, _ *connect.Request[boxrepov1.ListFilesRequest]) (*connect.Response[boxrepov1.ListFilesResponse], error) {
	if err := f.record(ctx, "ListFiles"); err != nil {
		return nil, err
	}
	return connect.NewResponse(&boxrepov1.ListFilesResponse{Files: []*boxrepov1.FileEntry{
		{Path: "models/orders.sql", Sha: "a1"},
		{Path: "profiles.yml", Sha: "a2"},
		{Path: "keys/deploy.pem", Sha: "a3"},
		{Path: "dbt_project.yml", Sha: "a4"},
	}}), nil
}

func (f *fakeWorkspace) GetFile(ctx context.Context, req *connect.Request[boxrepov1.GetFileRequest]) (*connect.Response[boxrepov1.GetFileResponse], error) {
	if err := f.record(ctx, "GetFile"); err != nil {
		return nil, err
	}
	if req.Msg.Repo == "pipelines" {
		return connect.NewResponse(&boxrepov1.GetFileResponse{Content: "source_type: rest_api\n", Sha: "a1", PipelineId: "p1", Version: "7"}), nil
	}
	return connect.NewResponse(&boxrepov1.GetFileResponse{Content: "select 1 -- " + req.Msg.Path, Sha: "a1"}), nil
}

func (f *fakeWorkspace) PutFile(ctx context.Context, req *connect.Request[boxrepov1.PutFileRequest]) (*connect.Response[boxrepov1.PutFileResponse], error) {
	if err := f.record(ctx, "PutFile"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	f.puts = append(f.puts, req.Msg)
	f.mu.Unlock()
	if req.Msg.Repo == "pipelines" {
		return connect.NewResponse(&boxrepov1.PutFileResponse{Sha: "b2", CommitSha: "c2", Adopted: true, PipelineId: "p1", Version: "8"}), nil
	}
	return connect.NewResponse(&boxrepov1.PutFileResponse{Sha: "b2", CommitSha: "c2"}), nil
}

func (f *fakeWorkspace) ListNotifications(ctx context.Context, _ *connect.Request[notificationv1.ListNotificationsRequest]) (*connect.Response[notificationv1.ListNotificationsResponse], error) {
	if err := f.record(ctx, "ListNotifications"); err != nil {
		return nil, err
	}
	return connect.NewResponse(&notificationv1.ListNotificationsResponse{UnreadCount: 1, Notifications: []*notificationv1.Notification{{Id: "n1", Title: "Pipeline failed"}}}), nil
}

func (f *fakeWorkspace) ListWorkflows(ctx context.Context, _ *connect.Request[workflowv1.ListWorkflowsRequest]) (*connect.Response[workflowv1.ListWorkflowsResponse], error) {
	if err := f.record(ctx, "ListWorkflows"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out := []*workflowv1.Workflow{{
		Id: "w1", Name: "nightly", Schedule: "0 0 * * *", Enabled: true, LastRunStatus: "failed", LastRunAt: "2026-01-02T05:00:00Z",
		Steps: []*workflowv1.WorkflowStep{{Kind: "pipeline", RefId: "p1", Name: "orders"}, {Kind: "transformation", RefId: "t1", Name: "marts", Position: 1}},
	}}
	for _, w := range f.workflows {
		out = append(out, w)
	}
	return connect.NewResponse(&workflowv1.ListWorkflowsResponse{Workflows: out}), nil
}

func (f *fakeWorkspace) GetWorkflow(ctx context.Context, req *connect.Request[workflowv1.GetWorkflowRequest]) (*connect.Response[workflowv1.GetWorkflowResponse], error) {
	if err := f.record(ctx, "GetWorkflow"); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if w, ok := f.workflows[req.Msg.Id]; ok {
		return connect.NewResponse(&workflowv1.GetWorkflowResponse{Workflow: w}), nil
	}
	if req.Msg.Id != "w1" {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("workflow not found"))
	}
	return connect.NewResponse(&workflowv1.GetWorkflowResponse{
		Workflow: &workflowv1.Workflow{
			Id: "w1", Name: "nightly", Schedule: "0 0 * * *", Enabled: true,
			Steps: []*workflowv1.WorkflowStep{{Kind: "pipeline", RefId: "p1", Name: "orders"}, {Kind: "transformation", RefId: "t1", Name: "marts", Position: 1}},
		},
		RecentRuns: []*workflowv1.WorkflowRun{{
			Id: "wr1", WorkflowId: "w1", Status: "failed", Trigger: "schedule", ErrorMessage: "step 0 failed",
			StepRuns: []*workflowv1.WorkflowStepRun{
				{Position: 0, Kind: "pipeline", RefId: "p1", Name: "orders", Status: "failed", PipelineRunId: "r1", ErrorMessage: dltStepError},
				{Position: 1, Kind: "transformation", RefId: "t1", Name: "marts", Status: "skipped"},
			},
		}, {
			Id: "wr0", WorkflowId: "w1", Status: "success", Trigger: "schedule",
			StepRuns: []*workflowv1.WorkflowStepRun{
				{Position: 0, Kind: "pipeline", RefId: "p1", Name: "orders", Status: "success", PipelineRunId: "r0", Warnings: eventsWarnings},
				{Position: 1, Kind: "transformation", RefId: "t1", Name: "marts", Status: "success"},
			},
		}},
	}), nil
}

func (f *fakeWorkspace) ListWorkflowRuns(ctx context.Context, req *connect.Request[workflowv1.ListWorkflowRunsRequest]) (*connect.Response[workflowv1.ListWorkflowRunsResponse], error) {
	if err := f.record(ctx, "ListWorkflowRuns"); err != nil {
		return nil, err
	}
	// Two pages of one run each.
	if req.Msg.PageToken == "" {
		return connect.NewResponse(&workflowv1.ListWorkflowRunsResponse{Runs: []*workflowv1.WorkflowRun{{Id: "wr2", Status: "success"}}, NextPageToken: "page2"}), nil
	}
	return connect.NewResponse(&workflowv1.ListWorkflowRunsResponse{Runs: []*workflowv1.WorkflowRun{{Id: "wr1", Status: "failed"}}}), nil
}

func (f *fakeWorkspace) TriggerWorkflow(ctx context.Context, req *connect.Request[workflowv1.TriggerWorkflowRequest]) (*connect.Response[workflowv1.TriggerWorkflowResponse], error) {
	if err := f.record(ctx, "TriggerWorkflow"); err != nil {
		return nil, err
	}
	return connect.NewResponse(&workflowv1.TriggerWorkflowResponse{Run: &workflowv1.WorkflowRun{Id: "wr3", WorkflowId: req.Msg.Id, Status: "pending", Trigger: "manual"}}), nil
}

func (f *fakeWorkspace) CancelWorkflowRun(ctx context.Context, req *connect.Request[workflowv1.CancelWorkflowRunRequest]) (*connect.Response[workflowv1.CancelWorkflowRunResponse], error) {
	if err := f.record(ctx, "CancelWorkflowRun"); err != nil {
		return nil, err
	}
	if req.Msg.RunId == "wr-done" { // as the API: a finished run
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("the workflow run has already finished"))
	}
	return connect.NewResponse(&workflowv1.CancelWorkflowRunResponse{Run: &workflowv1.WorkflowRun{
		Id: req.Msg.RunId, WorkflowId: req.Msg.WorkflowId, Status: "running", CancelRequestedAt: "2026-12-27T10:00:00Z",
	}}), nil
}

func (f *fakeWorkspace) CreateWorkflow(ctx context.Context, req *connect.Request[workflowv1.CreateWorkflowRequest]) (*connect.Response[workflowv1.CreateWorkflowResponse], error) {
	if err := f.record(ctx, "CreateWorkflow"); err != nil {
		return nil, err
	}
	w := &workflowv1.Workflow{Id: "w2", Name: req.Msg.Name, Description: req.Msg.Description, Schedule: req.Msg.Schedule, Enabled: true, Steps: req.Msg.Steps, Version: "7"}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.workflows == nil {
		f.workflows = map[string]*workflowv1.Workflow{}
	}
	f.workflows[w.Id] = w
	return connect.NewResponse(&workflowv1.CreateWorkflowResponse{Workflow: w}), nil
}

func (f *fakeWorkspace) UpdateWorkflow(ctx context.Context, req *connect.Request[workflowv1.UpdateWorkflowRequest]) (*connect.Response[workflowv1.UpdateWorkflowResponse], error) {
	if err := f.record(ctx, "UpdateWorkflow"); err != nil {
		return nil, err
	}
	if req.Msg.ExpectedVersion == "" { // as the API (server.requiredVersion)
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("expected_version is required"))
	}
	w := &workflowv1.Workflow{Id: req.Msg.Id, Name: req.Msg.Name, Description: req.Msg.Description, Schedule: req.Msg.Schedule, Enabled: req.Msg.Enabled, Steps: req.Msg.Steps, Version: "8"}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updates = append(f.updates, req.Msg)
	if f.workflows == nil {
		f.workflows = map[string]*workflowv1.Workflow{}
	}
	f.workflows[w.Id] = w
	return connect.NewResponse(&workflowv1.UpdateWorkflowResponse{Workflow: w}), nil
}

func (f *fakeWorkspace) SetWorkflowEnabled(ctx context.Context, req *connect.Request[workflowv1.SetWorkflowEnabledRequest]) (*connect.Response[workflowv1.SetWorkflowEnabledResponse], error) {
	if err := f.record(ctx, "SetWorkflowEnabled"); err != nil {
		return nil, err
	}
	if req.Msg.ExpectedVersion == "" { // as the API (server.requiredVersion)
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("expected_version is required"))
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	w, ok := f.workflows[req.Msg.Id]
	if !ok {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("workflow not found"))
	}
	w.Enabled = req.Msg.Enabled
	return connect.NewResponse(&workflowv1.SetWorkflowEnabledResponse{Workflow: w}), nil
}

// testJWKS returns a Keyfunc over a fresh ed25519 key and a signer for it (a
// twin of core's and server's helpers of the same name).
func testJWKS(t *testing.T) (keyfunc.Keyfunc, func(claims jwt.MapClaims) string) {
	t.Helper()
	ctx := context.Background()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jwk, err := jwkset.NewJWKFromKey(pub, jwkset.JWKOptions{
		Metadata: jwkset.JWKMetadataOptions{KID: "test-key", ALG: jwkset.AlgEdDSA, USE: jwkset.UseSig},
	})
	if err != nil {
		t.Fatal(err)
	}
	store := jwkset.NewMemoryStorage()
	if err := store.KeyWrite(ctx, jwk); err != nil {
		t.Fatal(err)
	}
	jwks, err := keyfunc.New(keyfunc.Options{Ctx: ctx, Storage: store})
	if err != nil {
		t.Fatal(err)
	}
	return jwks, func(claims jwt.MapClaims) string {
		token := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims)
		token.Header["kid"] = "test-key"
		s, err := token.SignedString(priv)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
}

// dltStepError is shaped like dlt's failure text: a preamble that names no
// cause, then the cause (here quoting a credential) a few lines down.
const dltStepError = "Pipeline execution failed at `step=extract` when processing package with `load_id=1.2` with exception:\n\n" +
	"<class 'dlt.extract.exceptions.ResourceExtractionError'>\n" +
	"connect postgresql://app:s3cret@db.example.test/x: refused"

// eventsWarnings is a load that took only the first page of two resources,
// one message carrying a credential in a URL.
var eventsWarnings = []*pipelinev1.RunWarning{
	{Code: "paginator_fallback", Message: "Resource clicks loaded a single page from https://app:s3cret@api.example.test/clicks", Params: map[string]string{"resource": "clicks"}},
	{Code: "paginator_fallback", Message: "Resource views loaded a single page only", Params: map[string]string{"resource": "views"}},
}
