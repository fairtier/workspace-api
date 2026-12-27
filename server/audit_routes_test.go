package server_test

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/mcpserver"
	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

// recordingRouter is a mux that only remembers what was mounted on it.
type recordingRouter struct{ patterns []string }

func (r *recordingRouter) Handle(p string, _ http.Handler) { r.patterns = append(r.patterns, p) }
func (r *recordingRouter) HandleFunc(p string, _ func(http.ResponseWriter, *http.Request)) {
	r.patterns = append(r.patterns, p)
}

// procedures expands a ConnectRPC service's mount ("/pkg.Service/") into its
// procedures, from the registry: what the handler would answer.
func procedures(t *testing.T, mount string) []string {
	t.Helper()
	name := protoreflect.FullName(strings.Trim(mount, "/"))
	d, err := protoregistry.GlobalFiles.FindDescriptorByName(name)
	if err != nil {
		t.Fatalf("%s: %v", mount, err)
	}
	sd := d.(protoreflect.ServiceDescriptor)
	out := make([]string, 0, sd.Methods().Len())
	for i := range sd.Methods().Len() {
		out = append(out, mount+string(sd.Methods().Get(i).Name()))
	}
	return out
}

// Every route the public mux serves is classified for the audit trail: each
// RPC of each mounted service, each plain-HTTP route, and the MCP endpoint
// (which records its own tool calls, per tool). A new route that nobody
// classified fails here, rather than going unrecorded.
func TestAuditRPCs_EveryRouteClassified(t *testing.T) {
	mux := &recordingRouter{}
	server.RegisterWorkspacePlane(mux, server.WorkspacePlaneServers{
		Health: &server.HealthServer{}, LakekeeperUsers: &server.LakekeeperUserServer{}, Warehouses: &server.WarehouseServer{},
		Snapshots: &server.SnapshotServer{}, Pipelines: &server.PipelineServer{}, Transformations: &server.TransformationServer{},
		PipelineAssist: &server.PipelineAssistServer{}, Assist: &server.AssistServer{}, BoxRepos: &server.BoxRepoServer{},
		Demo: &server.DemoServer{}, Notifications: &server.NotificationServer{}, Query: &server.QueryServer{},
		OAuthClients: &server.OAuthClientServer{}, Connections: &server.ConnectionServer{}, Workflows: &server.WorkflowServer{},
		AccessTokens: &server.AccessTokenServer{}, Dashboards: &server.DashboardServer{}, Audit: &server.AuditServer{},
		AlertWebhooks: &server.AlertWebhookServer{},
	}, connect.WithInterceptors())
	server.RegisterWorkspacePlainHTTP(mux, nil, core.UserAuth{}, nil, nil, nil, nil, nil, nil, "", nil)
	server.RegisterWorkspaceBootstrap(mux, nil, &server.WorkspaceBootstrap{})
	server.RegisterGitPushWebhook(mux, nil, &workspace.GitPushReceiver{})
	mcpserver.Register(mux, mcpserver.Backends{}, mcpserver.Options{AuthorizationServers: []string{"https://auth.example.test"}})

	// The MCP layer's own routes: /mcp records each tool call itself (the
	// tools call the handlers directly, past the interceptor); the rest are
	// discovery documents.
	mcpRoutes := []string{
		mcpserver.Path, "/.well-known/oauth-protected-resource", "/.well-known/oauth-protected-resource" + mcpserver.Path,
		mcpserver.AuthorizationServerMetadataPath,
	}
	var rpcs, seenMCP int
	for _, p := range mux.patterns {
		switch {
		case slices.Contains(mcpRoutes, p):
			seenMCP++
		case strings.HasPrefix(p, "/") && strings.HasSuffix(p, "/") && strings.Count(p, "/") == 2 && strings.Contains(p, "."):
			for _, proc := range procedures(t, p) {
				rpcs++
				if _, ok := server.AuditClassOf(proc); !ok {
					t.Errorf("%s is not classified for the audit trail: add it to auditRPCs", proc)
				}
			}
		default:
			if _, ok := server.AuditClassOf(p); !ok {
				t.Errorf("route %q is not classified for the audit trail: add it to auditHTTPRoutes", p)
			}
		}
	}
	if rpcs < 80 || seenMCP != len(mcpRoutes) {
		t.Fatalf("walked %d RPCs and %d MCP routes; the walk is broken", rpcs, seenMCP)
	}
}

// The changes are recorded: a sample that must never drift to "none".
func TestAuditRPCs_ChangesAreRecorded(t *testing.T) {
	for proc, want := range map[string]string{
		"/pipeline.v1.PipelineService/UpdatePipeline":                       "change",
		"/pipeline.v1.PipelineService/DeletePipeline":                       "change",
		"/boxrepo.v1.BoxRepoService/PutFile":                                "change",
		"/workflow.v1.WorkflowService/SetWorkflowEnabled":                   "change",
		"/pipeline.v1.PipelineService/SetPipelineEnabled":                   "change",
		"/transformation.v1.TransformationService/SetTransformationEnabled": "change",
		"/access_token.v1.AccessTokenService/CreateWorkspaceAccessToken":    "credential",
		"/lakekeeper_user.v1.LakekeeperUserService/AddUser":                 "credential",
		"/lakekeeper_user.v1.LakekeeperUserService/RotateUserSecret":        "credential",
		"/query.v1.QueryService/ExecuteQuery":                               "statement",
		"POST /filedrop/{pipelineID}/{filename}":                            "change",
		"GET /oauth/google/callback":                                        "credential",
	} {
		if got, _ := server.AuditClassOf(proc); got != want {
			t.Errorf("%s is %q, want %q", proc, got, want)
		}
	}
}
