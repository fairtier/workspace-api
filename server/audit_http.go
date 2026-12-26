package server

import (
	"context"
	"net/http"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// The plain-HTTP routes that change something record themselves: only their
// handlers know the caller (auditHTTPRoutes classifies every route).

// beginHTTP writes the pending row of a plain-HTTP change by a person's
// sign-in. A nil recorder records nothing and refuses nothing.
func (r *AuditRecorder) beginHTTP(ctx context.Context, route string, req *http.Request, caller core.UserID, uid string) (context.Context, *workspace.AuditScope, error) {
	if r == nil || r.Auditor == nil {
		return ctx, nil, nil
	}
	spec := auditHTTPRoutes[route]
	ev := &workspace.AuditEvent{
		CustomerSlug: r.Auditor.CustomerSlugFor(ctx, string(caller)),
		Category:     spec.category(),
		Action:       spec.action,
		Procedure:    route,
		ResourceKind: spec.kind,
		ResourceUID:  uid,
		Actor: workspace.AuditActor{
			Kind: workspace.AuditActorPerson, ID: string(caller), Label: r.Auditor.PersonLabel(ctx, string(caller)),
			CredentialKind: workspace.AuditCredSignIn, Client: workspace.AuditClientConsole,
			UserAgent: req.Header.Get("User-Agent"), CorrelationID: req.Header.Get("X-FairTier-Change-Id"),
			ClientIP: r.clientIP(req.Header, req.RemoteAddr),
		},
	}
	if uid != "" && r.Names != nil {
		if name, err := r.Names.AuditResourceName(ctx, ev.CustomerSlug, ev.ResourceKind, uid); err == nil {
			ev.ResourceName = name
		}
	}
	return r.Auditor.Begin(ctx, ev)
}

// finishHTTP completes it, classifying err as the RPCs do.
func finishHTTP(ctx context.Context, scope *workspace.AuditScope, err error) {
	if scope == nil {
		return
	}
	if err != nil && connect.CodeOf(err) == connect.CodeUnknown {
		err = domainError(err)
	}
	outcome, code := auditOutcome(err)
	scope.Finish(ctx, outcome, code, nil)
}
