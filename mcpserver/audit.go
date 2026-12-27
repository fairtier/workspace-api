package mcpserver

import (
	"context"
	"errors"
	"reflect"
	"strings"

	"connectrpc.com/connect"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/fairtier/workspace-api/server"
	"github.com/fairtier/workspace-api/workspace"
)

// Every tool call is recorded in the workspace's audit trail (docs/mcp.md §
// Audit). The tools call the ConnectRPC handlers directly, so the API's audit
// interceptor never sees them, and nothing is recorded twice:
//
//   - a write tool is a change event (action mcp.<tool>), begun before the
//     tool runs; a failure to begin refuses the call. The event is in the
//     context, so the commits the tool makes carry its trailer.
//   - a read tool is an access event, written once after the call, best
//     effort. It records that the call was made, never what it returned.
//
// What a call is about is read from its input and result by their JSON
// names: id, repo and path, expected_version; and the resource's id, slug and
// version in the result. Nothing else of either is recorded but the names of
// the input fields that were set.

// toolResourceKinds is the kind of resource each tool acts on.
var toolResourceKinds = map[string]string{
	"trigger_pipeline":       "pipeline",
	"create_pipeline":        "pipeline",
	"update_pipeline":        "pipeline",
	"get_pipeline":           "pipeline",
	"trigger_transformation": "transformation",
	"get_transformation":     "transformation",
	"trigger_workflow":       "workflow",
	"create_workflow":        "workflow",
	"update_workflow":        "workflow",
	"cancel_workflow_run":    "workflow",
	"get_workflow":           "workflow",
	"list_workflow_runs":     "workflow",
}

var errAuditUnavailable = errors.New("the workspace's audit log is unavailable, so this change was not made; try again shortly")

// toolCall is one tool call being recorded.
type toolCall struct {
	ctx   context.Context
	b     Backends
	scope *workspace.AuditScope
	// read is the access event a read tool writes after the call.
	read *workspace.AuditEvent
}

func beginToolCall(ctx context.Context, b Backends, name string, write bool, req *mcp.CallToolRequest, in any) (toolCall, error) {
	call := toolCall{ctx: ctx, b: b}
	if b.Audit == nil || b.Audit.Auditor == nil {
		return call, nil
	}
	ev := toolEvent(ctx, b.Audit, name, req, in)
	if !write {
		call.read = ev
		return call, nil
	}
	ev.Category = workspace.AuditChange
	cctx, scope, err := b.Audit.Auditor.Begin(ctx, ev)
	if err != nil {
		return call, errAuditUnavailable
	}
	call.ctx, call.scope = cctx, scope
	return call, nil
}

// toolEvent is a call's event as the tool begins: who, through what, about
// which resource. Category access; a write tool makes it a change.
func toolEvent(ctx context.Context, rec *server.AuditRecorder, name string, req *mcp.CallToolRequest, in any) *workspace.AuditEvent {
	a := rec.Auditor
	caller, _ := ctx.Value(callerCtxKey{}).(Caller)
	actor := caller.Actor
	if actor.Kind == workspace.AuditActorPerson && actor.Label == "" {
		actor.Label = a.PersonLabel(ctx, actor.ID)
	}
	if req != nil && req.Extra != nil && req.Extra.Header != nil {
		h := req.Extra.Header
		actor.UserAgent, actor.CorrelationID = h.Get("User-Agent"), h.Get("X-FairTier-Change-Id")
		actor.ClientIP = rec.ClientIP(h)
	}
	ev := &workspace.AuditEvent{
		CustomerSlug:  a.CustomerSlugFor(ctx, string(caller.UserID)),
		Category:      workspace.AuditAccess,
		Action:        "mcp." + name,
		Procedure:     name,
		Actor:         actor,
		ResourceKind:  toolResourceKinds[name],
		VersionBefore: jsonString(in, "expected_version"),
		Detail:        workspace.AuditDetail{Tool: name, Fields: setJSONFields(in)},
	}
	toolResource(ctx, rec, ev, in)
	return ev
}

// toolResource names the resource a call is about: a repository file by
// its repo and path, anything else by its id, resolved to its slug.
func toolResource(ctx context.Context, rec *server.AuditRecorder, ev *workspace.AuditEvent, in any) {
	if repo, path := jsonString(in, "repo"), jsonString(in, "path"); path != "" {
		ev.ResourceKind, ev.ResourceName = workspace.AuditResourceForPath(repo, path)
		return
	}
	if ev.ResourceKind == "" {
		return
	}
	ev.ResourceUID = cmpOr(jsonString(in, "id"), jsonString(in, "workflow_id"))
	if ev.ResourceUID == "" || rec.Names == nil {
		return
	}
	if n, err := rec.Names.AuditResourceName(ctx, ev.CustomerSlug, ev.ResourceKind, ev.ResourceUID); err == nil {
		ev.ResourceName = n
	}
}

// finish completes the call's event with how it ended and what it returned.
func (c toolCall) finish(err error, out any) {
	outcome, code := toolOutcome(err)
	uid, slug, version := resultIdentity(out)
	if c.scope != nil {
		c.scope.Finish(c.ctx, outcome, code, func(cmp *workspace.AuditCompletion) {
			cmp.ResourceUID = cmpOr(cmp.ResourceUID, uid)
			cmp.ResourceName = cmpOr(cmp.ResourceName, slug)
			if version != "" {
				cmp.VersionAfter = version
			}
		})
		return
	}
	if c.read == nil || c.b.Audit == nil {
		return
	}
	ev := c.read
	ev.Outcome, ev.ErrorCode = outcome, code
	ev.ResourceUID = cmpOr(ev.ResourceUID, uid)
	ev.ResourceName = cmpOr(ev.ResourceName, slug)
	c.b.Audit.Auditor.Record(c.ctx, ev)
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// toolOutcome is a tool error's outcome and code: the code of a ConnectRPC
// error the backend returned, "invalid" for the tool's own refusals. Never
// the text.
func toolOutcome(err error) (workspace.AuditOutcome, string) {
	if err == nil {
		return workspace.AuditOK, ""
	}
	if errors.Is(err, errWriteScope) {
		return workspace.AuditDenied, connect.CodePermissionDenied.String()
	}
	var cerr *connect.Error
	if !errors.As(err, &cerr) {
		// A tool's own errors (not a backend's) are argument checks.
		return workspace.AuditInvalid, ""
	}
	code := cerr.Code()
	switch code {
	case connect.CodePermissionDenied, connect.CodeUnauthenticated:
		return workspace.AuditDenied, code.String()
	case connect.CodeAborted:
		return workspace.AuditConflict, code.String()
	case connect.CodeInvalidArgument, connect.CodeAlreadyExists, connect.CodeNotFound,
		connect.CodeFailedPrecondition, connect.CodeOutOfRange:
		return workspace.AuditInvalid, code.String()
	}
	return workspace.AuditFailed, code.String()
}

// jsonFields walks a struct's fields by their JSON names.
func jsonFields(v any, fn func(name string, f reflect.Value) bool) {
	rv := reflect.ValueOf(v)
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return
		}
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct {
		return
	}
	rt := rv.Type()
	for i := range rt.NumField() {
		sf := rt.Field(i)
		if !sf.IsExported() {
			continue
		}
		name, _, _ := strings.Cut(sf.Tag.Get("json"), ",")
		if name == "" || name == "-" {
			continue
		}
		if !fn(name, rv.Field(i)) {
			return
		}
	}
}

// jsonString is the string (or *string) field with that JSON name, "" when
// absent.
func jsonString(v any, name string) string {
	var out string
	jsonFields(v, func(n string, f reflect.Value) bool {
		if n != name {
			return true
		}
		for f.Kind() == reflect.Pointer && !f.IsNil() {
			f = f.Elem()
		}
		if f.Kind() == reflect.String {
			out = f.String()
		}
		return false
	})
	return out
}

// setJSONFields names the input fields that were set.
func setJSONFields(v any) []string {
	var out []string
	jsonFields(v, func(n string, f reflect.Value) bool {
		if !f.IsZero() {
			out = append(out, n)
		}
		return true
	})
	return out
}

// resultIdentity is the id, slug and version a result names: at its top
// level, or in its first object field that has an id (the resource a save
// answers with).
func resultIdentity(out any) (uid, slug, version string) {
	uid, slug, version = jsonString(out, "id"), jsonString(out, "slug"), jsonString(out, "version")
	if uid != "" {
		return uid, slug, version
	}
	jsonFields(out, func(_ string, f reflect.Value) bool {
		if f.Kind() != reflect.Struct {
			return true
		}
		if id := jsonString(f.Interface(), "id"); id != "" {
			uid, slug, version = id, jsonString(f.Interface(), "slug"), jsonString(f.Interface(), "version")
			return false
		}
		return true
	})
	return uid, slug, version
}
