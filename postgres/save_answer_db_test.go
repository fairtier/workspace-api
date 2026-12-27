package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/crypto"
	connectionv1 "github.com/fairtier/workspace-api/proto/connection/v1"
	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	transformationv1 "github.com/fairtier/workspace-api/proto/transformation/v1"
	workflowv1 "github.com/fairtier/workspace-api/proto/workflow/v1"
	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

// Every write answers with the resource as stored: what a Get then returns,
// field by field, for each kind an infrastructure-as-code client drives
// (pipelines, transformations, workflows, connections), through the RPC
// handlers and a real database. A client takes a save's answer as the
// state it now holds; one that differs from the next read is a diff nobody
// made.
//
// Gated on TEST_DATABASE_URL like the other DB tests.

// sameAsRead fails for every field in which a save's answer differs from
// the read that follows it.
func sameAsRead(t *testing.T, what string, answer, read proto.Message) {
	t.Helper()
	a, r := answer.ProtoReflect(), read.ProtoReflect()
	fields := a.Descriptor().Fields()
	for i := range fields.Len() {
		fd := fields.Get(i)
		if !a.Get(fd).Equal(r.Get(fd)) {
			t.Errorf("%s: %s is %v in the answer, %v in a read", what, fd.Name(), show(a, fd), show(r, fd))
		}
	}
}

func show(m protoreflect.Message, fd protoreflect.FieldDescriptor) any {
	if !m.Has(fd) {
		return "(unset)"
	}
	return m.Get(fd).Interface()
}

// fingerprints is a keyed fingerprinter, so the answers' secret
// fingerprints are compared too, not "" with "".
var fingerprints = &workspace.SecretFingerprints{FP: crypto.NewHMACFingerprinter([]byte("0123456789abcdef0123456789abcdef")), Keyed: true}

func callerCtx() context.Context {
	return core.ContextWithUserID(context.Background(), "u-save-answer")
}

func TestSaveAnswer_Pipeline(t *testing.T) {
	ctx := callerCtx()
	f := newBoxFixture(t, "sa-pipe")
	svc := f.pipelineService()
	svc.RepoFiles = f.r // the file's state in git, as a box serves it
	srv := &server.PipelineServer{Service: svc, Fingerprints: fingerprints}
	get := func(id string) *pipelinev1.Pipeline {
		t.Helper()
		out, err := srv.GetPipeline(ctx, connect.NewRequest(&pipelinev1.GetPipelineRequest{Id: id}))
		if err != nil {
			t.Fatal(err)
		}
		return out.Msg.GetPipeline()
	}

	// A source_config the database stores in another form (key order,
	// spacing), and no write_disposition.
	created, err := srv.CreatePipeline(ctx, connect.NewRequest(&pipelinev1.CreatePipelineRequest{
		Slug: "orders", DisplayName: "Orders  (raw)", SourceType: "sql_database",
		SourceConfig:      `{ "tables" : ["t"],   "backend": "pyarrow", "chunk_size":50000 }`,
		SourceCredentials: `{"connection_string":"postgres://u:p@db.example.com/app"}`,
		DatasetName:       "raw_orders", Schedule: "0 6 * * *",
	}))
	if err != nil {
		t.Fatal(err)
	}
	c := created.Msg.GetPipeline()
	sameAsRead(t, "create", c, get(c.GetId()))
	if c.GetSourceCredentialsFingerprint() == "" {
		t.Error("create: no credentials fingerprint")
	}
	if c.GetWriteDisposition() != workspace.DefaultWriteDisposition || c.GetDisplayName() != "Orders  (raw)" {
		t.Errorf("create: write_disposition %q, display_name %q", c.GetWriteDisposition(), c.GetDisplayName())
	}

	// A run, so that the answer carries the last-run fields a read shows.
	started := time.Now().Add(-time.Minute)
	if err := f.r.CreatePipelineRun(context.Background(), &workspace.PipelineRun{
		PipelineID: workspace.PipelineID(c.GetId()), Status: "success", StartedAt: &started, CreatedAt: started,
	}); err != nil {
		t.Fatal(err)
	}

	// An update with an empty write_disposition: the same default as a
	// create.
	updated, err := srv.UpdatePipeline(ctx, connect.NewRequest(&pipelinev1.UpdatePipelineRequest{
		Id: c.GetId(), Slug: "orders", ExpectedVersion: c.GetVersion(), DisplayName: "Orders",
		SourceType: "sql_database", SourceConfig: `{"chunk_size":10000,"tables":["t", "u"],"backend":"pyarrow"}`,
		DatasetName: "raw_orders", Schedule: "0 7 * * *", Enabled: true,
	}))
	if err != nil {
		t.Fatal(err)
	}
	u := updated.Msg.GetPipeline()
	sameAsRead(t, "update", u, get(c.GetId()))
	if u.GetWriteDisposition() != workspace.DefaultWriteDisposition || u.GetDltName() == "" ||
		u.GetCreatedAt() != c.GetCreatedAt() || u.GetLastRunStatus() != "success" {
		t.Errorf("update: write_disposition %q, dlt_name %q, created_at %q (created %q), last_run_status %q",
			u.GetWriteDisposition(), u.GetDltName(), u.GetCreatedAt(), c.GetCreatedAt(), u.GetLastRunStatus())
	}
}

func TestSaveAnswer_Transformation(t *testing.T) {
	ctx := callerCtx()
	f := newBoxFixture(t, "sa-trans")
	p := f.pipeline(t, "orders")
	svc := &workspace.TransformationService{
		Workspaces: f.pipes.Workspaces, Transformations: f.r, Pipelines: f.r,
		Mirror: f.trans, Schemas: f.schemas, RepoFiles: f.r,
	}
	srv := &server.TransformationServer{Service: svc, Fingerprints: fingerprints}
	get := func(id string) *transformationv1.Transformation {
		t.Helper()
		out, err := srv.GetTransformation(ctx, connect.NewRequest(&transformationv1.GetTransformationRequest{Id: id}))
		if err != nil {
			t.Fatal(err)
		}
		return out.Msg.GetTransformation()
	}

	created, err := srv.CreateTransformation(ctx, connect.NewRequest(&transformationv1.CreateTransformationRequest{
		Slug: "marts", DisplayName: "Marts  (daily)", TriggerAfterPipelineSlug: p.Name, DbtSelector: "tag:daily",
	}))
	if err != nil {
		t.Fatal(err)
	}
	c := created.Msg.GetTransformation()
	sameAsRead(t, "create", c, get(c.GetId()))

	started := time.Now().Add(-time.Minute)
	if err := f.r.CreateTransformationRun(context.Background(), &workspace.TransformationRun{
		TransformationID: workspace.TransformationID(c.GetId()), Status: "success", StartedAt: &started, CreatedAt: started,
	}); err != nil {
		t.Fatal(err)
	}

	updated, err := srv.UpdateTransformation(ctx, connect.NewRequest(&transformationv1.UpdateTransformationRequest{
		Id: c.GetId(), Slug: "marts", ExpectedVersion: c.GetVersion(), DisplayName: "Marts",
		Schedule: "0 8 * * *", TriggerAfterPipelineSlug: p.Name, Enabled: true,
	}))
	if err != nil {
		t.Fatal(err)
	}
	u := updated.Msg.GetTransformation()
	sameAsRead(t, "update", u, get(c.GetId()))
	if u.GetCreatedAt() != c.GetCreatedAt() || u.GetLastRunStatus() != "success" || u.GetRepoRef() != "main" {
		t.Errorf("update: created_at %q (created %q), last_run_status %q, repo_ref %q",
			u.GetCreatedAt(), c.GetCreatedAt(), u.GetLastRunStatus(), u.GetRepoRef())
	}
}

func TestSaveAnswer_Workflow(t *testing.T) {
	ctx := callerCtx()
	f := newBoxFixture(t, "sa-flow")
	p := f.pipeline(t, "orders")
	tr := f.transformation(t, "marts", "")
	svc := &workspace.WorkflowService{
		Workspaces: f.pipes.Workspaces, Workflows: f.r, Pipelines: f.r, Transformations: f.r,
		Mirror: f.flows, Schemas: f.schemas, RepoFiles: f.r,
	}
	srv := &server.WorkflowServer{Service: svc}
	get := func(id string) *workflowv1.Workflow {
		t.Helper()
		out, err := srv.GetWorkflow(ctx, connect.NewRequest(&workflowv1.GetWorkflowRequest{Id: id}))
		if err != nil {
			t.Fatal(err)
		}
		return out.Msg.GetWorkflow()
	}
	steps := []*workflowv1.WorkflowStep{
		{Kind: "pipeline", RefSlug: p.Name},
		{Kind: "transformation", RefSlug: tr.Name},
	}

	created, err := srv.CreateWorkflow(ctx, connect.NewRequest(&workflowv1.CreateWorkflowRequest{
		Slug: "nightly", DisplayName: "Nightly  run", Schedule: "0 2 * * *", Steps: steps,
	}))
	if err != nil {
		t.Fatal(err)
	}
	c := created.Msg.GetWorkflow()
	sameAsRead(t, "create", c, get(c.GetId()))
	// Kept as given, as a pipeline's and a transformation's are.
	if c.GetDisplayName() != "Nightly  run" {
		t.Errorf("create: display_name %q, want it as given", c.GetDisplayName())
	}
	// Not with whitespace around it: INVALID_ARGUMENT, on display_name.
	_, err = srv.CreateWorkflow(ctx, connect.NewRequest(&workflowv1.CreateWorkflowRequest{
		Slug: "nightly-2", DisplayName: "Nightly ", Steps: steps,
	}))
	if field := violationField(err); connect.CodeOf(err) != connect.CodeInvalidArgument || field != "display_name" {
		t.Errorf("padded create: %v (field %q), want INVALID_ARGUMENT on display_name", err, field)
	}

	updated, err := srv.UpdateWorkflow(ctx, connect.NewRequest(&workflowv1.UpdateWorkflowRequest{
		Id: c.GetId(), Slug: "nightly", ExpectedVersion: c.GetVersion(), DisplayName: "Nightly",
		Description: "every night", Schedule: "0 3 * * *", Enabled: true, Steps: steps[:1],
	}))
	if err != nil {
		t.Fatal(err)
	}
	u := updated.Msg.GetWorkflow()
	sameAsRead(t, "update", u, get(c.GetId()))

	paused, err := srv.SetWorkflowEnabled(ctx, connect.NewRequest(&workflowv1.SetWorkflowEnabledRequest{
		Id: c.GetId(), Enabled: false, ExpectedVersion: u.GetVersion(),
	}))
	if err != nil {
		t.Fatal(err)
	}
	sameAsRead(t, "set enabled", paused.Msg.GetWorkflow(), get(c.GetId()))
	if paused.Msg.GetWorkflow().GetEnabled() {
		t.Error("set enabled: still enabled")
	}
}

func TestSaveAnswer_Connection(t *testing.T) {
	ctx := callerCtx()
	f := newBoxFixture(t, "sa-conn")
	t.Cleanup(func() {
		_, _ = f.r.DB.Exec(`DELETE FROM connections WHERE customer_slug = $1`, f.slug)
	})
	srv := &server.ConnectionServer{
		Workspaces:   f.pipes.Workspaces,
		Service:      &workspace.ConnectionService{Connections: f.r, GoogleOAuth: f.r},
		Fingerprints: fingerprints,
	}
	grant := func(email string) string {
		t.Helper()
		id := uuid.NewString()
		if err := f.r.CreateGoogleOAuthGrant(context.Background(), &workspace.GoogleOAuthGrant{
			GrantID: id, CustomerSlug: f.slug, UserSub: "u", RefreshToken: "rt-" + id,
			Email: email, ClientID: "client", Scopes: []string{"https://www.googleapis.com/auth/spreadsheets.readonly"},
			ExpiresAt: time.Now().Add(time.Hour),
		}); err != nil {
			t.Fatal(err)
		}
		return id
	}
	get := func(id string) *connectionv1.Connection {
		t.Helper()
		out, err := srv.GetConnection(ctx, connect.NewRequest(&connectionv1.GetConnectionRequest{Id: id}))
		if err != nil {
			t.Fatal(err)
		}
		return out.Msg.GetConnection()
	}

	created, err := srv.CreateConnection(ctx, connect.NewRequest(&connectionv1.CreateConnectionRequest{
		Slug: "finance", DisplayName: "Finance  team",
		Source: &connectionv1.CreateConnectionRequest_GoogleGrantId{GoogleGrantId: grant("finance@example.com")},
	}))
	if err != nil {
		t.Fatal(err)
	}
	c := created.Msg.GetConnection()
	sameAsRead(t, "create", c, get(c.GetId()))
	if c.GetDisplayName() != "Finance  team" || c.GetCreatedAt() == "" {
		t.Errorf("create: display_name %q, created_at %q", c.GetDisplayName(), c.GetCreatedAt())
	}

	renamed, err := srv.UpdateConnection(ctx, connect.NewRequest(&connectionv1.UpdateConnectionRequest{
		Id: c.GetId(), Slug: "finance", ExpectedVersion: c.GetVersion(), DisplayName: "Finance",
	}))
	if err != nil {
		t.Fatal(err)
	}
	r := renamed.Msg.GetConnection()
	sameAsRead(t, "rename", r, get(c.GetId()))

	// A re-authorization and a rename in one update: two writes.
	both, err := srv.UpdateConnection(ctx, connect.NewRequest(&connectionv1.UpdateConnectionRequest{
		Id: c.GetId(), Slug: "finance", ExpectedVersion: r.GetVersion(), DisplayName: "Finance team",
		Source: &connectionv1.UpdateConnectionRequest_GoogleGrantId{GoogleGrantId: grant("finance@example.com")},
	}))
	if err != nil {
		t.Fatal(err)
	}
	sameAsRead(t, "reauthorize and rename", both.Msg.GetConnection(), get(c.GetId()))

	// The same account signing in again through a create: a reconnect of
	// the connection it has.
	again, err := srv.CreateConnection(ctx, connect.NewRequest(&connectionv1.CreateConnectionRequest{
		Source: &connectionv1.CreateConnectionRequest_GoogleGrantId{GoogleGrantId: grant("finance@example.com")},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if again.Msg.GetConnection().GetId() != c.GetId() {
		t.Fatalf("reconnect made connection %q, want %q", again.Msg.GetConnection().GetId(), c.GetId())
	}
	sameAsRead(t, "reconnect", again.Msg.GetConnection(), get(c.GetId()))
}

// violationField is the field of err's ValidationErrors detail, or "".
func violationField(err error) string {
	var cerr *connect.Error
	if !errors.As(err, &cerr) {
		return ""
	}
	for _, d := range cerr.Details() {
		v, derr := d.Value()
		if ve, ok := v.(*pipelinev1.ValidationErrors); derr == nil && ok && len(ve.GetViolations()) > 0 {
			return ve.GetViolations()[0].GetField()
		}
	}
	return ""
}
