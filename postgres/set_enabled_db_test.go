package postgres

import (
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect"

	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	transformationv1 "github.com/fairtier/workspace-api/proto/transformation/v1"
	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

// A pipeline or transformation stored before display names were refused
// with whitespace at their ends cannot be saved whole any more (an update
// sends its whole state, name included), but it can still be turned off
// and on: Set*Enabled writes the flag alone, keeps the stored name, and
// answers with what a read then shows. An agent may turn it off, not on.
//
// Gated on TEST_DATABASE_URL like the other DB tests.

const legacyName = " Orders (legacy) "

func TestSetPipelineEnabled_LegacyDisplayName(t *testing.T) {
	ctx := callerCtx()
	f := newBoxFixture(t, "se-pipe")
	p := f.pipeline(t, "orders") // written by the store, which checks no name
	if _, err := f.r.DB.ExecContext(ctx, `UPDATE pipelines SET display_name = $1 WHERE id = $2`, legacyName, p.ID); err != nil {
		t.Fatal(err)
	}
	f.render(t)
	svc := f.pipelineService()
	svc.RepoFiles = f.r
	srv := &server.PipelineServer{Service: svc, Fingerprints: fingerprints}
	get := func() *pipelinev1.Pipeline {
		t.Helper()
		out, err := srv.GetPipeline(ctx, connect.NewRequest(&pipelinev1.GetPipelineRequest{Id: string(p.ID)}))
		if err != nil {
			t.Fatal(err)
		}
		return out.Msg.GetPipeline()
	}
	cur := get()

	// The whole-state update is refused on the stored name...
	_, err := srv.UpdatePipeline(ctx, connect.NewRequest(&pipelinev1.UpdatePipelineRequest{
		Id: cur.GetId(), Slug: cur.GetSlug(), DisplayName: cur.GetDisplayName(), ExpectedVersion: cur.GetVersion(),
		SourceType: cur.GetSourceType(), SourceConfig: cur.GetSourceConfig(), DatasetName: cur.GetDatasetName(),
		Schedule: cur.GetSchedule(), WriteDisposition: cur.GetWriteDisposition(), Enabled: false,
	}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("whole update of a legacy name: %v, want INVALID_ARGUMENT (else this test shows nothing)", err)
	}

	// ...the flag alone is not.
	off, err := srv.SetPipelineEnabled(ctx, connect.NewRequest(&pipelinev1.SetPipelineEnabledRequest{
		Id: cur.GetId(), Enabled: false, ExpectedVersion: cur.GetVersion(),
	}))
	if err != nil {
		t.Fatal(err)
	}
	got := off.Msg.GetPipeline()
	sameAsRead(t, "disable", got, get())
	if got.GetEnabled() || got.GetDisplayName() != legacyName || got.GetVersion() == cur.GetVersion() {
		t.Errorf("disable: enabled %v, display_name %q, version %s (was %s)", got.GetEnabled(), got.GetDisplayName(), got.GetVersion(), cur.GetVersion())
	}

	if file := f.git.repo("pipelines")["pipelines/orders.yaml"]; !strings.Contains(file, "enabled: false") {
		t.Errorf("the file does not say disabled:\n%s", file)
	}

	// A stale version writes nothing.
	_, err = srv.SetPipelineEnabled(ctx, connect.NewRequest(&pipelinev1.SetPipelineEnabledRequest{
		Id: cur.GetId(), Enabled: true, ExpectedVersion: cur.GetVersion(),
	}))
	if connect.CodeOf(err) != connect.CodeAborted || get().GetEnabled() {
		t.Errorf("stale enable: %v", err)
	}

	// An agent may not turn it back on; a person may.
	agent := workspace.ContextWithAgentCall(ctx)
	_, err = srv.SetPipelineEnabled(agent, connect.NewRequest(&pipelinev1.SetPipelineEnabledRequest{
		Id: cur.GetId(), Enabled: true, ExpectedVersion: got.GetVersion(),
	}))
	var refused *workspace.ErrAgentMayNotStart
	if connect.CodeOf(err) != connect.CodePermissionDenied || !errors.As(err, &refused) {
		t.Errorf("agent's enable: %v, want PERMISSION_DENIED", err)
	}
	on, err := srv.SetPipelineEnabled(ctx, connect.NewRequest(&pipelinev1.SetPipelineEnabledRequest{
		Id: cur.GetId(), Enabled: true, ExpectedVersion: got.GetVersion(),
	}))
	if err != nil || !on.Msg.GetPipeline().GetEnabled() {
		t.Fatalf("person's enable: %v", err)
	}
	sameAsRead(t, "enable", on.Msg.GetPipeline(), get())
}

func TestSetTransformationEnabled_LegacyDisplayName(t *testing.T) {
	ctx := callerCtx()
	f := newBoxFixture(t, "se-trans")
	p := f.pipeline(t, "orders")
	tr := f.transformation(t, "marts", p.ID)
	if _, err := f.r.DB.ExecContext(ctx, `UPDATE transformations SET display_name = $1 WHERE id = $2`, legacyName, tr.ID); err != nil {
		t.Fatal(err)
	}
	f.render(t)
	svc := &workspace.TransformationService{
		Workspaces: f.pipes.Workspaces, Transformations: f.r, Pipelines: f.r,
		Mirror: f.trans, Schemas: f.schemas, RepoFiles: f.r, FileStates: f.trans,
	}
	srv := &server.TransformationServer{Service: svc, Fingerprints: fingerprints}
	get := func() *transformationv1.Transformation {
		t.Helper()
		out, err := srv.GetTransformation(ctx, connect.NewRequest(&transformationv1.GetTransformationRequest{Id: string(tr.ID)}))
		if err != nil {
			t.Fatal(err)
		}
		return out.Msg.GetTransformation()
	}
	cur := get()

	_, err := srv.UpdateTransformation(ctx, connect.NewRequest(&transformationv1.UpdateTransformationRequest{
		Id: cur.GetId(), Slug: cur.GetSlug(), DisplayName: cur.GetDisplayName(), ExpectedVersion: cur.GetVersion(),
		TriggerAfterPipelineSlug: p.Name, Enabled: false,
	}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("whole update of a legacy name: %v, want INVALID_ARGUMENT (else this test shows nothing)", err)
	}

	// An agent may turn it off.
	agent := workspace.ContextWithAgentCall(ctx)
	off, err := srv.SetTransformationEnabled(agent, connect.NewRequest(&transformationv1.SetTransformationEnabledRequest{
		Id: cur.GetId(), Enabled: false, ExpectedVersion: cur.GetVersion(),
	}))
	if err != nil {
		t.Fatal(err)
	}
	got := off.Msg.GetTransformation()
	sameAsRead(t, "disable", got, get())
	if got.GetEnabled() || got.GetDisplayName() != legacyName {
		t.Errorf("disable: enabled %v, display_name %q", got.GetEnabled(), got.GetDisplayName())
	}
	if file := f.git.repo("transformations")["transformations/marts.yaml"]; !strings.Contains(file, "enabled: false") {
		t.Errorf("the file does not say disabled:\n%s", file)
	}

	_, err = srv.SetTransformationEnabled(agent, connect.NewRequest(&transformationv1.SetTransformationEnabledRequest{
		Id: cur.GetId(), Enabled: true, ExpectedVersion: got.GetVersion(),
	}))
	if connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Errorf("agent's enable: %v, want PERMISSION_DENIED", err)
	}
	_, err = srv.SetTransformationEnabled(ctx, connect.NewRequest(&transformationv1.SetTransformationEnabledRequest{
		Id: cur.GetId(), Enabled: true, ExpectedVersion: cur.GetVersion(),
	}))
	if connect.CodeOf(err) != connect.CodeAborted {
		t.Errorf("stale enable: %v, want ABORTED", err)
	}
	on, err := srv.SetTransformationEnabled(ctx, connect.NewRequest(&transformationv1.SetTransformationEnabledRequest{
		Id: cur.GetId(), Enabled: true, ExpectedVersion: got.GetVersion(),
	}))
	if err != nil || !on.Msg.GetTransformation().GetEnabled() {
		t.Fatalf("person's enable: %v", err)
	}
	sameAsRead(t, "enable", on.Msg.GetTransformation(), get())
}
