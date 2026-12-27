package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/crypto"
	pipelinev1 "github.com/fairtier/workspace-api/proto/pipeline/v1"
	workflowv1 "github.com/fairtier/workspace-api/proto/workflow/v1"
	"github.com/fairtier/workspace-api/proto/workflow/v1/workflowv1connect"
	"github.com/fairtier/workspace-api/workspace"
)

const auditTestUser = core.UserID("customer-acme/alice")

func newAuditRecorder(t *testing.T) (*AuditRecorder, *workspace.MemoryAuditLog) {
	t.Helper()
	log := &workspace.MemoryAuditLog{}
	return &AuditRecorder{
		Auditor: &workspace.Auditor{
			Log:         log,
			Workspaces:  &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme", CasdoorOrg: "customer-acme"}},
			Fingerprint: crypto.NewHMACFingerprinter([]byte("0123456789abcdef0123456789abcdef")),
			Keyed:       true,
			Members:     &workspace.StaticMemberDirectory{Members: []workspace.Member{{Subject: auditTestUser, Name: "alice"}}},
		},
		ConsoleClientID: "console-client",
		ClientIPHeader:  "X-Forwarded-For",
	}, log
}

// The fields whose values the trail may hold: a resource's identity and the
// version the caller expected. Every other value is only named.
var auditIdentityFields = map[protoreflect.Name]bool{
	"id": true, "slug": true, "expected_version": true, "repo": true, "path": true, "sha": true,
	"provider": true, "user_id": true, "pipeline_id": true, "workflow_id": true,
}

// fillSentinels sets every scalar field of m, at any depth, to a value that
// names it: "ident-<field>" for an identity field, "SENTINEL-<field>" for any
// other. Lists and maps get one entry; messages are filled to depth 4.
func fillSentinels(m protoreflect.Message, depth int) {
	fields := m.Descriptor().Fields()
	for i := range fields.Len() {
		fd := fields.Get(i)
		if fd.ContainingOneof() != nil && !fd.HasOptionalKeyword() && m.WhichOneof(fd.ContainingOneof()) != nil {
			continue
		}
		val := func() (protoreflect.Value, bool) {
			s := "SENTINEL-" + string(fd.Name())
			if auditIdentityFields[fd.Name()] {
				s = "ident-" + string(fd.Name())
			}
			switch fd.Kind() {
			case protoreflect.StringKind:
				return protoreflect.ValueOfString(s), true
			case protoreflect.BytesKind:
				return protoreflect.ValueOfBytes([]byte(s)), true
			}
			return protoreflect.Value{}, false
		}
		switch {
		case fd.IsMap():
			if fd.MapKey().Kind() != protoreflect.StringKind {
				continue
			}
			mp := m.Mutable(fd).Map()
			k := protoreflect.ValueOfString("SENTINEL-key").MapKey()
			if fd.MapValue().Kind() == protoreflect.MessageKind {
				if depth > 0 {
					v := mp.NewValue()
					fillSentinels(v.Message(), depth-1)
					mp.Set(k, v)
				}
			} else if fd.MapValue().Kind() == protoreflect.StringKind {
				mp.Set(k, protoreflect.ValueOfString("SENTINEL-mapvalue"))
			}
		case fd.IsList():
			l := m.Mutable(fd).List()
			if fd.Kind() == protoreflect.MessageKind {
				if depth > 0 {
					v := l.NewElement()
					fillSentinels(v.Message(), depth-1)
					l.Append(v)
				}
			} else if v, ok := val(); ok {
				l.Append(v)
			}
		case fd.Kind() == protoreflect.MessageKind:
			if depth > 0 {
				fillSentinels(m.Mutable(fd).Message(), depth-1)
			}
		default:
			if v, ok := val(); ok {
				m.Set(fd, v)
			}
		}
	}
}

func methodTypes(t *testing.T, procedure string) (protoreflect.MessageType, protoreflect.MessageType) {
	t.Helper()
	svc, method, _ := strings.Cut(strings.TrimPrefix(procedure, "/"), "/")
	d, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(svc))
	if err != nil {
		t.Fatalf("%s: %v", procedure, err)
	}
	md := d.(protoreflect.ServiceDescriptor).Methods().ByName(protoreflect.Name(method))
	in, err := protoregistry.GlobalTypes.FindMessageByName(md.Input().FullName())
	if err != nil {
		t.Fatal(err)
	}
	out, err := protoregistry.GlobalTypes.FindMessageByName(md.Output().FullName())
	if err != nil {
		t.Fatal(err)
	}
	return in, out
}

// No value of a request lands in the trail except a resource's identity,
// whatever the request carries and however the handler fails: every field of
// every recorded RPC is filled with a sentinel, the handler fails with the
// sentinel in its message and in a violation's description (an engine's
// error text, echoed), and the stored rows must not contain it.
func TestAudit_NoRequestValueLeaks(t *testing.T) {
	rec, log := newAuditRecorder(t)
	ctx := core.ContextWithUserID(context.Background(), auditTestUser)
	n := 0
	for procedure, spec := range auditRPCs {
		if spec.class == auditNone {
			continue
		}
		inType, outType := methodTypes(t, procedure)
		msg := inType.New()
		fillSentinels(msg, 4)
		failure := connect.NewError(connect.CodeInternal, errors.New("duckdb: SENTINEL-engine-error at 10.1.2.3"))
		if d, err := connect.NewErrorDetail(&pipelinev1.ValidationErrors{Violations: []*pipelinev1.FieldViolation{{Field: "source_config.url", Description: "SENTINEL-violation"}}}); err == nil {
			failure.AddDetail(d)
		}
		h := http.Header{"User-Agent": {"agent/1"}}
		cctx, scope, err := rec.begin(ctx, spec, procedure, h, "192.0.2.1:1234", msg.Interface())
		if err != nil {
			t.Fatalf("%s: begin: %v", procedure, err)
		}
		rec.finish(cctx, scope, spec, outType.New().Interface(), failure)
		n++
	}
	if n < 30 {
		t.Fatalf("only %d recorded RPCs; the walk is broken", n)
	}
	events := log.Events()
	if len(events) != n {
		t.Fatalf("%d events for %d calls", len(events), n)
	}
	for _, ev := range events {
		b, _ := json.Marshal(ev)
		if strings.Contains(string(b), "SENTINEL") || strings.Contains(string(b), "10.1.2.3") {
			t.Errorf("%s leaked a value into the trail: %s", ev.Procedure, b)
		}
		if ev.Outcome != workspace.AuditFailed || ev.ErrorCode != "internal" {
			t.Errorf("%s: outcome %s/%s, want failed/internal", ev.Procedure, ev.Outcome, ev.ErrorCode)
		}
	}
}

// Every field that looks like it carries a secret is marked debug_redact, so
// the trail fingerprints it instead of naming nothing at all; a new one that
// is not fails here.
func TestAudit_SecretLookingFieldsAreRedacted(t *testing.T) {
	secretish := regexp.MustCompile(`(secret|password|passphrase|private_key|api_key|_token$|^token$|credentials?$)`)
	// Not secrets: names of a secret, ids, page cursors, token metadata.
	notSecret := regexp.MustCompile(`(page_token|_ref$|_name$|secret_names|_id$|_ids$|has_|_set$|_prefix$|token_type|_kind$)`)
	n := 0
	protoregistry.GlobalFiles.RangeFiles(func(fd protoreflect.FileDescriptor) bool {
		opts, _ := fd.Options().(*descriptorpb.FileOptions)
		if !strings.HasPrefix(opts.GetGoPackage(), "github.com/fairtier/workspace-api/proto/") {
			return true
		}
		var walk func(protoreflect.MessageDescriptors)
		walk = func(ms protoreflect.MessageDescriptors) {
			for i := range ms.Len() {
				md := ms.Get(i)
				walk(md.Messages())
				// Responses never reach the request extractor.
				if strings.HasSuffix(string(md.Name()), "Response") {
					continue
				}
				for j := range md.Fields().Len() {
					f := md.Fields().Get(j)
					name := string(f.Name())
					if f.Kind() != protoreflect.StringKind && f.Kind() != protoreflect.BytesKind {
						continue
					}
					if secretish.MatchString(name) && !notSecret.MatchString(name) {
						n++
						if !isRedacted(f) {
							t.Errorf("%s looks like a secret but is not [debug_redact = true]", f.FullName())
						}
					}
				}
			}
		}
		walk(fd.Messages())
		return true
	})
	if n < 10 {
		t.Fatalf("found only %d secret fields; the walk is broken", n)
	}
}

// A secret field is a keyed fingerprint: the same value twice compares
// equal, the value itself is nowhere.
func TestAudit_SecretsAreFingerprinted(t *testing.T) {
	rec, log := newAuditRecorder(t)
	ctx := core.ContextWithUserID(context.Background(), auditTestUser)
	spec := auditRPCs["/pipeline.v1.PipelineService/UpdatePipeline"]
	for range 2 {
		req := &pipelinev1.UpdatePipelineRequest{Id: "p1", SourceCredentials: `{"api_key": "hunter2"}`}
		cctx, scope, err := rec.begin(ctx, spec, "/pipeline.v1.PipelineService/UpdatePipeline", http.Header{}, "", req)
		if err != nil {
			t.Fatal(err)
		}
		rec.finish(cctx, scope, spec, nil, nil)
	}
	evs := log.Events()
	b, _ := json.Marshal(evs)
	if strings.Contains(string(b), "hunter2") {
		t.Fatal("the secret is in the trail")
	}
	if len(evs[0].Detail.Secrets) != 1 || evs[0].Detail.Secrets[0].Field != "source_credentials" {
		t.Fatalf("secrets = %+v", evs[0].Detail.Secrets)
	}
}

// fakeWorkflows answers UpdateWorkflow and counts the calls that reached it.
type fakeWorkflows struct {
	workflowv1connect.UnimplementedWorkflowServiceHandler
	calls atomic.Int32
	err   error
}

func (f *fakeWorkflows) UpdateWorkflow(_ context.Context, req *connect.Request[workflowv1.UpdateWorkflowRequest]) (*connect.Response[workflowv1.UpdateWorkflowResponse], error) {
	f.calls.Add(1)
	if f.err != nil {
		return nil, f.err
	}
	return connect.NewResponse(&workflowv1.UpdateWorkflowResponse{Workflow: &workflowv1.Workflow{Id: req.Msg.Id, Slug: "nightly", Version: "9"}}), nil
}

func (f *fakeWorkflows) GetWorkflow(_ context.Context, req *connect.Request[workflowv1.GetWorkflowRequest]) (*connect.Response[workflowv1.GetWorkflowResponse], error) {
	f.calls.Add(1)
	return connect.NewResponse(&workflowv1.GetWorkflowResponse{Workflow: &workflowv1.Workflow{Id: req.Msg.Id}}), nil
}

// identify stands in for the auth interceptor: it puts the caller from the
// test's headers into the context.
type identify func(context.Context, http.Header) context.Context

func (f identify) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		return next(f(ctx, req.Header()), req)
	}
}

func (f identify) WrapStreamingClient(n connect.StreamingClientFunc) connect.StreamingClientFunc {
	return n
}

func (f identify) WrapStreamingHandler(n connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return n
}

func workflowClient(t *testing.T, rec *AuditRecorder, h *fakeWorkflows, who identify) workflowv1connect.WorkflowServiceClient {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle(workflowv1connect.NewWorkflowServiceHandler(h, connect.WithInterceptors(who, NewAuditInterceptor(rec))))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return workflowv1connect.NewWorkflowServiceClient(srv.Client(), srv.URL)
}

func asPerson(azp string) identify {
	return func(ctx context.Context, _ http.Header) context.Context {
		ctx = core.ContextWithUserID(ctx, auditTestUser)
		return core.ContextWithTokenProfile(ctx, core.TokenProfile{Subject: string(auditTestUser), DisplayName: "Alice A.", AuthorizedParty: azp})
	}
}

func TestAudit_ChangeIsRecordedWithVersions(t *testing.T) {
	rec, log := newAuditRecorder(t)
	h := &fakeWorkflows{}
	c := workflowClient(t, rec, h, asPerson("console-client"))
	req := connect.NewRequest(&workflowv1.UpdateWorkflowRequest{Id: "w1", ExpectedVersion: "8", Description: "x"})
	req.Header().Set("X-FairTier-Change-Id", "apply-42")
	if _, err := c.UpdateWorkflow(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetWorkflow(context.Background(), connect.NewRequest(&workflowv1.GetWorkflowRequest{Id: "w1"})); err != nil {
		t.Fatal(err)
	}
	evs := log.Events()
	if len(evs) != 1 {
		t.Fatalf("events = %+v, want only the update (reads are not recorded)", evs)
	}
	ev := evs[0]
	if ev.Action != "workflow.update" || ev.Outcome != workspace.AuditOK || ev.CustomerSlug != "acme" ||
		ev.ResourceUID != "w1" || ev.ResourceName != "nightly" || ev.VersionBefore != "8" || ev.VersionAfter != "9" {
		t.Errorf("event = %+v", ev)
	}
	if ev.Actor.Kind != workspace.AuditActorPerson || ev.Actor.Label != "Alice A." || ev.Actor.Client != workspace.AuditClientConsole ||
		ev.Actor.CredentialKind != workspace.AuditCredSignIn || ev.Actor.CorrelationID != "apply-42" {
		t.Errorf("actor = %+v", ev.Actor)
	}
	if ev.FinishedAt == nil || ev.TraceID != "" && len(ev.TraceID) != 32 {
		t.Errorf("finished_at/trace = %v/%q", ev.FinishedAt, ev.TraceID)
	}
}

// A sign-in from another client than the Console is "api".
func TestAudit_OtherClientIsAPI(t *testing.T) {
	rec, log := newAuditRecorder(t)
	c := workflowClient(t, rec, &fakeWorkflows{}, asPerson("some-cli"))
	if _, err := c.UpdateWorkflow(context.Background(), connect.NewRequest(&workflowv1.UpdateWorkflowRequest{Id: "w1"})); err != nil {
		t.Fatal(err)
	}
	if got := log.Events()[0].Actor.Client; got != workspace.AuditClientAPI {
		t.Errorf("client = %q", got)
	}
}

// With the trail down the change is refused before the handler runs, and
// the refusal names no database.
func TestAudit_FailsClosed(t *testing.T) {
	rec, log := newAuditRecorder(t)
	log.SetErr(errors.New("dial tcp 10.9.9.9:5432: connection refused"))
	h := &fakeWorkflows{}
	c := workflowClient(t, rec, h, asPerson(""))
	_, err := c.UpdateWorkflow(context.Background(), connect.NewRequest(&workflowv1.UpdateWorkflowRequest{Id: "w1"}))
	if connect.CodeOf(err) != connect.CodeUnavailable || strings.Contains(err.Error(), "10.9.9.9") {
		t.Fatalf("err = %v, want UNAVAILABLE naming no database", err)
	}
	if h.calls.Load() != 0 {
		t.Fatal("the handler ran a change that was not recorded")
	}
	// A read is not recorded, so it is not refused either.
	if _, err := c.GetWorkflow(context.Background(), connect.NewRequest(&workflowv1.GetWorkflowRequest{Id: "w1"})); err != nil {
		t.Fatalf("read refused with the trail down: %v", err)
	}
}

// A refused change is recorded with its code, never its text; a stale write
// records the version it lost to.
func TestAudit_RefusalsAreRecorded(t *testing.T) {
	for _, tc := range []struct {
		err     error
		outcome workspace.AuditOutcome
		code    string
		after   string
	}{
		{connect.NewError(connect.CodePermissionDenied, errors.New("not yours")), workspace.AuditDenied, "permission_denied", ""},
		{connect.NewError(connect.CodeInvalidArgument, errors.New("bad cron")), workspace.AuditInvalid, "invalid_argument", ""},
		{conflictErr("12"), workspace.AuditConflict, "aborted", "12"},
		{connect.NewError(connect.CodeUnavailable, errors.New("gitea down")), workspace.AuditFailed, "unavailable", ""},
	} {
		rec, log := newAuditRecorder(t)
		c := workflowClient(t, rec, &fakeWorkflows{err: tc.err}, asPerson(""))
		_, _ = c.UpdateWorkflow(context.Background(), connect.NewRequest(&workflowv1.UpdateWorkflowRequest{Id: "w1", ExpectedVersion: "11"}))
		ev := log.Events()[0]
		if ev.Outcome != tc.outcome || ev.ErrorCode != tc.code || ev.VersionAfter != tc.after {
			t.Errorf("%v: event %s/%s after %q", tc.err, ev.Outcome, ev.ErrorCode, ev.VersionAfter)
		}
		b, _ := json.Marshal(ev)
		if msg := connect.CodeOf(tc.err).String(); strings.Contains(string(b), strings.TrimPrefix(tc.err.Error(), msg+": ")) {
			t.Errorf("the error text is in the trail: %s", b)
		}
	}
}

func conflictErr(current string) error {
	e := connect.NewError(connect.CodeAborted, errors.New("changed since you read it"))
	if d, err := connect.NewErrorDetail(&pipelinev1.VersionConflict{CurrentVersion: current}); err == nil {
		e.AddDetail(d)
	}
	return e
}

// Who a token's call is: a person's token is that person, through the API,
// named by its prefix; a workspace token is the token itself.
func TestAudit_TokenActors(t *testing.T) {
	person := &workspace.AccessToken{ID: "t-1", Name: "laptop", Prefix: "ftw_1a2b", UserSub: auditTestUser, OwnerKind: workspace.TokenOwnedByPerson}
	ws := &workspace.AccessToken{ID: "t-2", Name: "terraform", Prefix: "ftw_9z8y", UserSub: auditTestUser, OwnerKind: workspace.TokenOwnedByWorkspace}
	for _, tc := range []struct {
		tok       *workspace.AccessToken
		kind, id  string
		label     string
		mintedBy  string
		credLabel string
	}{
		{person, workspace.AuditActorPerson, string(auditTestUser), "alice", "", "access token ftw_1a2b… (laptop)"},
		{ws, workspace.AuditActorToken, string(ws.Principal()), "terraform", string(auditTestUser), "access token ftw_9z8y… (terraform)"},
	} {
		rec, log := newAuditRecorder(t)
		tok := tc.tok
		c := workflowClient(t, rec, &fakeWorkflows{}, func(ctx context.Context, _ http.Header) context.Context {
			return ContextWithAccessToken(core.ContextWithUserID(ctx, tok.Principal()), tok)
		})
		if _, err := c.UpdateWorkflow(context.Background(), connect.NewRequest(&workflowv1.UpdateWorkflowRequest{Id: "w1"})); err != nil {
			t.Fatal(err)
		}
		a := log.Events()[0].Actor
		if a.Kind != tc.kind || a.ID != tc.id || a.Label != tc.label || a.CredentialID != tok.ID ||
			a.CredentialLabel != tc.credLabel || a.Client != workspace.AuditClientAPI || log.Events()[0].Detail.MintedBy != tc.mintedBy {
			t.Errorf("%s: actor = %+v minted_by %q", tok.Name, a, log.Events()[0].Detail.MintedBy)
		}
	}
}

// ExecuteQuery is recorded only when the statement writes, and then as its
// kind and size.
func TestAudit_StatementsOnlyWhenTheyWrite(t *testing.T) {
	rec, _ := newAuditRecorder(t)
	rec.IsReadOnlySQL = func(sql string) bool { return strings.HasPrefix(strings.ToUpper(strings.TrimSpace(sql)), "SELECT") }
	spec := auditRPCs["/query.v1.QueryService/ExecuteQuery"]
	if rec.records(spec, sqlRequest("SELECT * FROM t")) {
		t.Error("a SELECT is recorded")
	}
	if !rec.records(spec, sqlRequest("CREATE TABLE t AS SELECT 1")) {
		t.Error("a CREATE is not recorded")
	}
	for in, want := range map[string]string{
		"  create table x": "CREATE", "(SELECT 1)": "SELECT", "SENTINEL drop": "other", "": "other", "ünïcode": "other",
	} {
		if got := statementKind(in); got != want {
			t.Errorf("statementKind(%q) = %q, want %q", in, got, want)
		}
	}
}

// Headers are the client's word: whatever they hold, the row is written
// (sanitised), and the change goes through; only a database error refuses.
func TestAudit_HostileHeaders(t *testing.T) {
	rec, log := newAuditRecorder(t)
	ctx := core.ContextWithUserID(context.Background(), auditTestUser)
	spec := auditRPCs["/workflow.v1.WorkflowService/UpdateWorkflow"]
	// Set on the map directly: Go's client refuses to send some of these,
	// other clients do not.
	for _, h := range []http.Header{
		{"User-Agent": {strings.Repeat("A", 10000)}, "X-Forwarded-For": {"not-an-ip"}},
		{"User-Agent": {"evil\u202e\u0007agent\x00"}, "X-Fairtier-Change-Id": {"x\u2028y\r\nFairTier-Event: forged"}, "X-Forwarded-For": {"1.2.3.4, 999.1.1.1"}},
		{"User-Agent": {"\xff\xfe broken utf8"}, "X-Forwarded-For": {"10.0.0.1", "::ffff:198.51.100.7"}},
	} {
		cctx, scope, err := rec.begin(ctx, spec, "/workflow.v1.WorkflowService/UpdateWorkflow", h, "", &workflowv1.UpdateWorkflowRequest{Id: "w1"})
		if err != nil {
			t.Fatalf("%v: refused: %v", h, err)
		}
		rec.finish(cctx, scope, spec, nil, nil)
	}
	evs := log.Events()
	if len(evs) != 3 {
		t.Fatalf("%d events", len(evs))
	}
	for _, ev := range evs {
		for _, s := range []string{ev.Actor.UserAgent, ev.Actor.CorrelationID} {
			if len(s) > 200 || strings.ContainsAny(s, "\x00\x07\r\n\u202e\u2028") || !isValidUTF8(s) {
				t.Errorf("header stored unsanitised: %q", s)
			}
		}
	}
	if evs[0].Actor.ClientIP.IsValid() || evs[1].Actor.ClientIP.IsValid() {
		t.Errorf("an invalid address was stored: %v %v", evs[0].Actor.ClientIP, evs[1].Actor.ClientIP)
	}
	// The last value is the one the workspace's own proxy appended.
	if evs[2].Actor.ClientIP != netip.MustParseAddr("198.51.100.7") {
		t.Errorf("client ip = %v", evs[2].Actor.ClientIP)
	}
}

func isValidUTF8(s string) bool { return strings.ToValidUTF8(s, "") == s }

func sqlRequest(sql string) proto.Message {
	inType, _ := methodTypesNoT("/query.v1.QueryService/ExecuteQuery")
	m := inType.New()
	m.Set(m.Descriptor().Fields().ByName("sql"), protoreflect.ValueOfString(sql))
	return m.Interface()
}

func methodTypesNoT(procedure string) (protoreflect.MessageType, error) {
	svc, method, _ := strings.Cut(strings.TrimPrefix(procedure, "/"), "/")
	d, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(svc))
	if err != nil {
		return nil, err
	}
	md := d.(protoreflect.ServiceDescriptor).Methods().ByName(protoreflect.Name(method))
	if md == nil {
		return nil, fmt.Errorf("no %s", procedure)
	}
	return protoregistry.GlobalTypes.FindMessageByName(md.Input().FullName())
}
