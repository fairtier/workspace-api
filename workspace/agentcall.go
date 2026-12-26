package workspace

import "context"

// An agent call is a request an agent makes: one that arrived at /mcp, with
// either credential accepted there (a workspace:read or workspace:write
// access token, or an OAuth token issued for the MCP resource). The ConnectRPC
// API never accepts those (it takes a Console sign-in or a workspace:manage
// token), so the endpoint is the boundary, and the MCP server marks every call
// it makes (ContextWithAgentCall). A context value only: nothing a client
// sends can set it.
//
// One rule holds on every agent route: an agent starts no data flow. A
// pipeline, workflow or transformation it creates starts disabled, it may
// not turn a disabled one on, it may not run a disabled one, and it may not
// point a transformation at other code (docs/mcp.md § "No new data flow
// from an agent"). Code an engine runs, which has no off switch, it changes
// only as a proposal a person merges (proposal.go). Why: an agent acts on
// what it reads (table contents, files, error messages), and data that
// carries instructions must not be enough to start loading from somewhere
// new or on a schedule nobody chose. Disabling, editing what already runs,
// and testing a source's connection stay open. A person enables and runs in
// the Console, and merges in git.

type agentCallKey struct{}

// ContextWithAgentCall marks ctx as an agent's call.
func ContextWithAgentCall(ctx context.Context) context.Context {
	return context.WithValue(ctx, agentCallKey{}, true)
}

// IsAgentCall reports whether ctx is an agent's call.
func IsAgentCall(ctx context.Context) bool {
	v, _ := ctx.Value(agentCallKey{}).(bool)
	return v
}

// The refusals of the rule, as the agent reads them.
const (
	// AgentCreatesDisabledMsg is also the MCP tool's refusal of an
	// explicit enabled: true on create.
	AgentCreatesDisabledMsg = "a pipeline an agent creates starts disabled; a person enables it"
	msgAgentEnables         = "an agent may not enable a disabled pipeline; a person enables it in the Console"
	msgAgentRunsDisabled    = "this pipeline is disabled; enable it in the Console first"

	msgAgentCreatesDisabledWorkflow = "a workflow an agent creates starts disabled; a person enables it"
	msgAgentEnablesWorkflow         = "an agent may not enable a disabled workflow; a person enables it in the Console"
	msgAgentRunsDisabledWorkflow    = "this workflow is disabled; enable it in the Console first"
)

// ErrAgentMayNotStart is an agent call refused by the rule above: the
// change or run would start a data flow. It maps to permission_denied: the
// caller's kind may not do it, and a person's act in the Console clears it.
type ErrAgentMayNotStart struct{ Msg string }

func (e *ErrAgentMayNotStart) Error() string { return e.Msg }

// agentMayNotEnable refuses an agent call that takes enabled from was to now.
func agentMayNotEnable(ctx context.Context, was, now bool, msg string) error {
	if IsAgentCall(ctx) && !was && now {
		return &ErrAgentMayNotStart{Msg: msg}
	}
	return nil
}
