package mcpserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"

	"github.com/google/jsonschema-go/jsonschema"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// A tool is one MCP tool bound to its handler. Adding one is a toolset()
// entry plus a handler: readTool(...) or writeTool(...) with an input struct
// (jsonschema tags become the argument descriptions the agent reads), an
// output struct, and a func(ctx, Backends, In) (Out, error). The ctx a
// handler receives already carries the caller as the ConnectRPC handlers
// expect it, and write tools have already had their scope checked.
type tool struct {
	name     string
	write    bool
	register func(*mcp.Server, Backends)
}

// toolset is every tool, in the order tools/list reports them.
func toolset() []tool {
	return []tool{
		// The overview an agent starts from.
		readTool("workspace_status", "What is broken or stale", workspaceStatusDesc, workspaceStatus),
		// The lakehouse.
		readTool("list_tables", "List tables", listTablesDesc, listTables),
		readTool("describe_table", "Describe a table", describeTableDesc, describeTable),
		readTool("run_query", "Run a read-only SQL query", runQueryDesc, runQuery),
		// Ingestion.
		readTool("list_pipelines", "List pipelines", listPipelinesDesc, listPipelines),
		readTool("get_pipeline", "Get a pipeline and its recent runs", getPipelineDesc, getPipeline),
		writeTool("trigger_pipeline", "Run a pipeline now", triggerPipelineDesc, effects{destructive: true, openWorld: true}, triggerPipeline),
		writeTool("create_pipeline", "Create a pipeline", createPipelineDesc, effects{destructive: true, openWorld: true}, createPipeline),
		writeTool("update_pipeline", "Change a pipeline", updatePipelineDesc, effects{destructive: true, idempotent: true, openWorld: true}, updatePipeline),
		// Transformation.
		readTool("list_transformations", "List transformations", listTransformationsDesc, listTransformations),
		readTool("get_transformation", "Get a transformation and its recent runs", getTransformationDesc, getTransformation),
		writeTool("trigger_transformation", "Run a transformation now", triggerTransformationDesc, effects{destructive: true}, triggerTransformation),
		// Orchestration.
		readTool("list_workflows", "List workflows", listWorkflowsDesc, listWorkflows),
		readTool("get_workflow", "Get a workflow and its recent runs", getWorkflowDesc, getWorkflow),
		readTool("list_workflow_runs", "List a workflow's runs", listWorkflowRunsDesc, listWorkflowRuns),
		writeTool("trigger_workflow", "Run a workflow now", triggerWorkflowDesc, effects{destructive: true, openWorld: true}, triggerWorkflow),
		writeTool("create_workflow", "Create a workflow", createWorkflowDesc, effects{}, createWorkflow),
		writeTool("update_workflow", "Change a workflow", updateWorkflowDesc, effects{destructive: true, idempotent: true}, updateWorkflow),
		writeTool("cancel_workflow_run", "Cancel a workflow run", cancelWorkflowRunDesc, effects{destructive: true, idempotent: true}, cancelWorkflowRun),
		// What pipelines connect with and write to.
		readTool("list_connections", "List connections", listConnectionsDesc, listConnections),
		readTool("list_warehouses", "List warehouses", listWarehousesDesc, listWarehouses),
		// The workspace's git repositories.
		readTool("list_repo_files", "List repository files", listRepoFilesDesc, listRepoFiles),
		readTool("read_repo_file", "Read a repository file", readRepoFileDesc, readRepoFile),
		writeTool("write_repo_file", "Write a repository file", writeRepoFileDesc, effects{destructive: true, idempotent: true}, writeRepoFile),
		readTool("get_repo_file_status", "Check whether Rill loaded a file", getRepoFileStatusDesc, getRepoFileStatus),
		readTool("get_file_schema", "Get a definition file's JSON Schema", getFileSchemaDesc, getFileSchema),
		// Status.
		readTool("list_notifications", "List notifications", listNotificationsDesc, listNotifications),
		readTool("list_changes", "Who changed what", listChangesDesc, listChanges),
		readTool("machine_status", "The machine's backups, jobs, deploys and headroom", machineStatusDesc, machineStatus),
	}
}

// toolRateClasses are the tools whose rate budget is not the default one
// (workspace.RateRead for a read tool, workspace.RateWrite for a write tool):
// SQL on the query engine (list_tables and describe_table run SQL there too,
// and a describe binds the table in the catalog), and the triggers, which
// start work on the machine.
var toolRateClasses = map[string]workspace.RateClass{
	"run_query":              workspace.RateQuery,
	"list_tables":            workspace.RateQuery,
	"describe_table":         workspace.RateQuery,
	"trigger_pipeline":       workspace.RateTrigger,
	"trigger_transformation": workspace.RateTrigger,
	"trigger_workflow":       workspace.RateTrigger,
}

// toolRateClass is the rate budget a call of the tool spends.
func toolRateClass(name string, write bool) workspace.RateClass {
	if c, ok := toolRateClasses[name]; ok {
		return c
	}
	if write {
		return workspace.RateWrite
	}
	return workspace.RateRead
}

type handlerFunc[In, Out any] func(ctx context.Context, b Backends, in In) (Out, error)

// effects are a write tool's MCP annotations. Hints only — no client may base
// a security decision on them — but they are what makes a client ask before
// running a tool.
type effects struct {
	destructive bool
	idempotent  bool
	openWorld   bool
}

func readTool[In, Out any](name, title, desc string, h handlerFunc[In, Out]) tool {
	ann := &mcp.ToolAnnotations{Title: title, ReadOnlyHint: true, OpenWorldHint: new(false)}
	return newTool(name, desc, ann, false, h)
}

func writeTool[In, Out any](name, title, desc string, e effects, h handlerFunc[In, Out]) tool {
	ann := &mcp.ToolAnnotations{
		Title:           title,
		DestructiveHint: new(e.destructive),
		IdempotentHint:  e.idempotent,
		OpenWorldHint:   new(e.openWorld),
	}
	return newTool(name, desc+writeScopeNote, ann, true, h)
}

// inputSchema is the schema the SDK would infer for In, except that a
// jsonObject argument is described as the JSON object it is.
func inputSchema[In any]() *jsonschema.Schema {
	s, err := jsonschema.For[In](&jsonschema.ForOptions{TypeSchemas: map[reflect.Type]*jsonschema.Schema{
		reflect.TypeFor[jsonObject](): {Type: "object"},
	}})
	if err != nil {
		panic(fmt.Sprintf("input schema for %T: %v", *new(In), err))
	}
	return s
}

// outputSchema is the schema the SDK would infer for Out, with every object
// left open to properties it does not list. The SDK closes each struct
// (additionalProperties: false), and a client checks a result against the
// tools/list it fetched when its session began: a field a later release adds
// to a result would then fail every call of a session older than the
// release. Results grow by adding fields (docs/mcp.md), so they declare what
// they have, not what they will never have. Inputs stay closed.
func outputSchema[Out any]() *jsonschema.Schema {
	rt := reflect.TypeFor[Out]()
	if rt.Kind() == reflect.Pointer {
		// With a schema given, the SDK no longer turns a nil *T result into
		// T's zero value, so a nil result would fail its own schema.
		panic(fmt.Sprintf("tool result type %v: return a struct, not a pointer", rt))
	}
	s, err := jsonschema.ForType(rt, &jsonschema.ForOptions{})
	if err != nil {
		panic(fmt.Sprintf("output schema for %v: %v", rt, err))
	}
	raw, err := json.Marshal(s)
	if err != nil {
		panic(fmt.Sprintf("output schema for %v: %v", rt, err))
	}
	var tree any
	if err := json.Unmarshal(raw, &tree); err != nil {
		panic(fmt.Sprintf("output schema for %v: %v", rt, err))
	}
	raw, err = json.Marshal(openObjects(tree))
	if err != nil {
		panic(fmt.Sprintf("output schema for %v: %v", rt, err))
	}
	open := new(jsonschema.Schema)
	if err := json.Unmarshal(raw, open); err != nil {
		panic(fmt.Sprintf("output schema for %v: %v", rt, err))
	}
	return open
}

// openObjects drops every "additionalProperties": false in a schema tree.
func openObjects(v any) any {
	switch n := v.(type) {
	case map[string]any:
		if ap, ok := n["additionalProperties"].(bool); ok && !ap {
			delete(n, "additionalProperties")
		}
		for k, c := range n {
			n[k] = openObjects(c)
		}
	case []any:
		for i, c := range n {
			n[i] = openObjects(c)
		}
	}
	return v
}

const writeScopeNote = "\n\nRequires an access token with the workspace:write scope."

func newTool[In, Out any](name, desc string, ann *mcp.ToolAnnotations, write bool, h handlerFunc[In, Out]) tool {
	return tool{
		name:  name,
		write: write,
		register: func(s *mcp.Server, b Backends) {
			mcp.AddTool(s, &mcp.Tool{Name: name, Description: desc, Annotations: ann, InputSchema: inputSchema[In](), OutputSchema: outputSchema[Out]()},
				func(ctx context.Context, req *mcp.CallToolRequest, in In) (*mcp.CallToolResult, Out, error) {
					var zero Out
					ctx, err := callContext(ctx, req, write)
					if err != nil {
						return nil, zero, err
					}
					// Before the audit event: a refused call changes
					// nothing and is counted (metric, log line), not
					// recorded, so a flood cannot fill the trail.
					caller, _ := ctx.Value(callerCtxKey{}).(Caller)
					if err := b.Limits.Allow(ctx, caller.Rate, toolRateClass(name, write)); err != nil {
						return nil, zero, err
					}
					call, err := beginToolCall(ctx, b, name, write, req, in)
					if err != nil {
						return nil, zero, err
					}
					out, err := h(call.ctx, b, in)
					call.finish(err, out)
					if err != nil {
						return nil, zero, err
					}
					return nil, out, nil
				})
		},
	}
}

var errWriteScope = errors.New("this tool changes the workspace and needs an access token with the workspace:write scope; this token is read-only")

type callerCtxKey struct{}

// callContext authorizes a call and returns the context the backends expect:
// the caller as core.UserIDFromContext reads it, plus their profile for
// commit attribution.
func callContext(ctx context.Context, req *mcp.CallToolRequest, write bool) (context.Context, error) {
	ti := req.Extra.TokenInfo
	caller, ok := callerFromTokenInfo(ti)
	if !ok {
		return nil, errors.New("unauthenticated")
	}
	if write && !hasScope(ti, workspace.ScopeWorkspaceWrite) {
		return nil, errWriteScope
	}
	ctx = core.ContextWithUserID(ctx, caller.UserID)
	ctx = core.ContextWithTokenProfile(ctx, caller.Profile)
	// Every call made here is an agent's, whichever credential it carries:
	// the services hold it to the rule that an agent starts no data flow
	// (workspace/agentcall.go).
	ctx = workspace.ContextWithAgentCall(ctx)
	return context.WithValue(ctx, callerCtxKey{}, caller), nil
}
