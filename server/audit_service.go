package server

import (
	"context"
	"encoding/base64"
	"errors"
	"strings"
	"time"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	auditv1 "github.com/fairtier/workspace-api/proto/audit/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// AuditServer answers audit.v1.AuditService: the trail, read. A workspace
// administrator (Casdoor's isAdmin, asked through Members) sees every event;
// any other member and a workspace:manage token see the change and system
// events plus their own. The rule is one WHERE clause
// (workspace.AuditVisibility), applied to a single event too.
type AuditServer struct {
	Workspaces workspace.Resolver
	Log        workspace.AuditLog
	// Members says who is an administrator. Nil: nobody is, and everyone
	// gets the member's view.
	Members workspace.MemberDirectory
	// Tokens lists the access tokens a person owns, whose events are theirs
	// to see.
	Tokens AuditTokenLister
	// Pushers, optional, names who pushed the commit a git event lists
	// when the event was written before its push was known
	// (workspace.FillGitPushers).
	Pushers workspace.GitPusherReader
}

// AuditTokenLister lists a person's own access tokens.
type AuditTokenLister interface {
	ListAccessTokens(ctx context.Context, customerSlug string, userSub core.UserID) ([]workspace.AccessToken, error)
}

const (
	auditPageDefault = 50
	auditPageMax     = 200
)

// viewer resolves the caller's workspace and what of its trail they see (nil:
// everything).
func (s *AuditServer) viewer(ctx context.Context) (string, *workspace.AuditVisibility, error) {
	caller := core.UserIDFromContext(ctx)
	if caller == "" {
		return "", nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, caller)
	if err != nil {
		return "", nil, domainError(err)
	}
	if t := AccessTokenFromContext(ctx); t != nil {
		// A token sees its own events, not its owner's others.
		return ws.Slug, &workspace.AuditVisibility{ActorIDs: tokenActorIDs(t), CredentialIDs: []string{t.ID}}, nil
	}
	v, err := s.memberView(ctx, ws.Slug, caller)
	if err != nil {
		return "", nil, err
	}
	return ws.Slug, v, nil
}

// memberView is what a person sees: everything for an administrator, else
// the change and system events and their own, including their tokens'.
func (s *AuditServer) memberView(ctx context.Context, slug string, caller core.UserID) (*workspace.AuditVisibility, error) {
	// No directory (an embedder that configures none): the member's view.
	if s.Members != nil {
		role, _, _ := workspace.LookupRole(ctx, s.Members, nil, caller)
		switch role {
		case workspace.RoleNone:
			return nil, connect.NewError(connect.CodePermissionDenied, workspace.ErrNotMember)
		case workspace.RoleUnknown:
			return nil, connect.NewError(connect.CodeUnavailable, workspace.ErrMembersUnavailable)
		case workspace.RoleAdmin:
			return nil, nil
		}
	}
	v := &workspace.AuditVisibility{ActorIDs: []string{string(caller)}}
	if s.Tokens == nil {
		return v, nil
	}
	tokens, err := s.Tokens.ListAccessTokens(ctx, slug, caller)
	if err != nil {
		return nil, connect.NewError(connect.CodeUnavailable, errors.New("could not list your access tokens"))
	}
	for _, t := range tokens {
		v.CredentialIDs = append(v.CredentialIDs, t.ID)
	}
	return v, nil
}

func tokenActorIDs(t *workspace.AccessToken) []string {
	if t.WorkspaceOwned() {
		return []string{string(t.Principal())}
	}
	return nil
}

// visible applies the same rule as the WHERE clause to one event.
func visible(ev *workspace.AuditEvent, v *workspace.AuditVisibility) bool {
	if v == nil || ev.Category == workspace.AuditChange || ev.Category == workspace.AuditSystem {
		return true
	}
	for _, id := range v.ActorIDs {
		if id != "" && ev.Actor.ID == id {
			return true
		}
	}
	for _, id := range v.CredentialIDs {
		if id != "" && ev.Actor.CredentialID == id {
			return true
		}
	}
	return false
}

func (s *AuditServer) ListAuditEvents(ctx context.Context, req *connect.Request[auditv1.ListAuditEventsRequest]) (*connect.Response[auditv1.ListAuditEventsResponse], error) {
	slug, v, err := s.viewer(ctx)
	if err != nil {
		return nil, err
	}
	q, size, err := auditQueryFrom(req.Msg)
	if err != nil {
		return nil, err
	}
	q.CustomerSlug, q.VisibleTo = slug, v
	events, err := s.Log.ListAuditEvents(ctx, q)
	if err != nil {
		return nil, domainError(err)
	}
	out := &auditv1.ListAuditEventsResponse{}
	if len(events) > size {
		events = events[:size]
		out.NextPageToken = base64.RawURLEncoding.EncodeToString([]byte(events[size-1].ID))
	}
	workspace.FillGitPushers(ctx, s.Pushers, slug, events)
	out.Events = make([]*auditv1.AuditEvent, 0, len(events))
	for i := range events {
		out.Events = append(out.Events, AuditEventToPB(&events[i]))
	}
	return connect.NewResponse(out), nil
}

// auditQueryFrom is a request's query, and the page size it asked for (the
// query asks one more, to know whether a page follows).
func auditQueryFrom(m *auditv1.ListAuditEventsRequest) (workspace.AuditQuery, int, error) {
	q := workspace.AuditQuery{
		ResourceKind: m.GetResourceKind(), ResourceName: m.GetResourceName(), ResourceUID: m.GetResourceUid(),
		ActorID: m.GetActorId(), CredentialID: m.GetCredentialId(),
	}
	for _, c := range m.GetCategories() {
		switch cat := workspace.AuditCategory(c); cat {
		case workspace.AuditChange, workspace.AuditCredential, workspace.AuditAccess, workspace.AuditSystem:
			q.Categories = append(q.Categories, cat)
		default:
			return q, 0, connect.NewError(connect.CodeInvalidArgument, errors.New("categories: each must be change, credential, access or system"))
		}
	}
	var err error
	if q.Since, err = parseAuditTime("since", m.GetSince()); err != nil {
		return q, 0, err
	}
	if q.Until, err = parseAuditTime("until", m.GetUntil()); err != nil {
		return q, 0, err
	}
	if m.GetPageToken() != "" {
		raw, derr := base64.RawURLEncoding.DecodeString(m.GetPageToken())
		if derr != nil {
			return q, 0, connect.NewError(connect.CodeInvalidArgument, workspace.ErrInvalidPageToken)
		}
		q.Before = string(raw)
	}
	size := int(m.GetPageSize())
	if size <= 0 {
		size = auditPageDefault
	}
	size = min(size, auditPageMax)
	q.Limit = size + 1
	return q, size, nil
}

func parseAuditTime(field, s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, connect.NewError(connect.CodeInvalidArgument, errors.New(field+" must be an RFC 3339 time"))
	}
	return t, nil
}

func (s *AuditServer) GetAuditEvent(ctx context.Context, req *connect.Request[auditv1.GetAuditEventRequest]) (*connect.Response[auditv1.GetAuditEventResponse], error) {
	slug, v, err := s.viewer(ctx)
	if err != nil {
		return nil, err
	}
	notFound := connect.NewError(connect.CodeNotFound, workspace.ErrAuditEventNotFound)
	ev, err := s.Log.GetAuditEvent(ctx, slug, req.Msg.GetId())
	if errors.Is(err, workspace.ErrAuditEventNotFound) {
		return nil, notFound
	}
	if err != nil {
		return nil, domainError(err)
	}
	if !visible(ev, v) {
		return nil, notFound
	}
	if sha := req.Msg.GetCommitSha(); sha != "" && !madeCommit(ev, sha) {
		return nil, notFound
	}
	one := []workspace.AuditEvent{*ev}
	workspace.FillGitPushers(ctx, s.Pushers, slug, one)
	return connect.NewResponse(&auditv1.GetAuditEventResponse{Event: AuditEventToPB(&one[0])}), nil
}

// madeCommit reports whether the event lists the commit, by its full sha
// only: an abbreviation can be matched by a commit ground to share it.
func madeCommit(ev *workspace.AuditEvent, sha string) bool {
	sha = strings.ToLower(sha)
	if len(sha) != 40 && len(sha) != 64 {
		return false
	}
	for _, c := range ev.Commits {
		if strings.ToLower(c) == sha {
			return true
		}
	}
	return false
}

func rfc3339(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

// AuditEventToPB is an event's wire form.
func AuditEventToPB(ev *workspace.AuditEvent) *auditv1.AuditEvent {
	pb := &auditv1.AuditEvent{
		Id: ev.ID, ParentId: ev.ParentID, OccurredAt: rfc3339(ev.OccurredAt),
		Category: string(ev.Category), Action: ev.Action, Procedure: ev.Procedure,
		Outcome: string(ev.Outcome), ErrorCode: ev.ErrorCode,
		Actor: &auditv1.Actor{
			Kind: ev.Actor.Kind, Id: ev.Actor.ID, Label: ev.Actor.Label,
			CredentialKind: ev.Actor.CredentialKind, CredentialId: ev.Actor.CredentialID, CredentialLabel: ev.Actor.CredentialLabel,
			Client: ev.Actor.Client, UserAgent: ev.Actor.UserAgent, CorrelationId: ev.Actor.CorrelationID,
		},
		Resource:      &auditv1.Resource{Kind: ev.ResourceKind, Name: ev.ResourceName, Uid: ev.ResourceUID},
		VersionBefore: ev.VersionBefore, VersionAfter: ev.VersionAfter,
		Commits: append([]string{}, ev.Commits...), TraceId: ev.TraceID,
	}
	if ev.FinishedAt != nil {
		pb.FinishedAt = rfc3339(*ev.FinishedAt)
	}
	if ev.Actor.ClientIP.IsValid() {
		pb.Actor.ClientIp = ev.Actor.ClientIP.String()
	}
	d := ev.Detail
	pd := &auditv1.Detail{
		Fields: d.Fields, RunId: d.RunID, MintedBy: d.MintedBy, Scopes: d.Scopes, ExpiresAt: d.ExpiresAt,
		ClaimedAuthor: d.ClaimedAuthor, Pusher: d.Pusher, PusherSource: d.PusherSource, CommitsTotal: int32(min(d.CommitsTotal, 1<<30)), CommitsTruncated: d.CommitsTruncated,
		ErrorField: d.ErrorField, Tool: d.Tool, Truncated: d.Truncated,
	}
	for _, sf := range d.Secrets {
		pd.Secrets = append(pd.Secrets, &auditv1.SecretField{Field: sf.Field, Fingerprint: sf.Fingerprint})
	}
	for _, f := range d.Files {
		pd.Files = append(pd.Files, &auditv1.FileChange{
			Repo: f.Repo, Path: f.Path, Branch: f.Branch, BlobBefore: f.BlobBefore, BlobAfter: f.BlobAfter, Commit: f.Commit, Deleted: f.Deleted,
		})
	}
	if d.SQL != nil {
		pd.Sql = &auditv1.SqlStatement{Kind: d.SQL.Kind, Bytes: int32(min(d.SQL.Bytes, 1<<30))}
	}
	for _, p := range d.Pushes {
		pd.Pushes = append(pd.Pushes, &auditv1.Push{Pusher: p.Pusher, Source: p.Source, Ref: p.Ref, ReceivedAt: rfc3339(p.ReceivedAt)})
	}
	pd.PushesTruncated = d.PushesTruncated
	pb.Detail = pd
	return pb
}

// ListChanges is what MCP's list_changes reads: the change and system events
// of the caller's workspace, which every member may see, newest first.
// Access events are never in it, so one agent never sees what another read.
func (s *AuditServer) ListChanges(ctx context.Context, kind, name string, since time.Time, limit int) ([]workspace.AuditEvent, error) {
	caller := core.UserIDFromContext(ctx)
	if caller == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, caller)
	if err != nil {
		return nil, domainError(err)
	}
	events, err := s.Log.ListAuditEvents(ctx, workspace.AuditQuery{
		CustomerSlug: ws.Slug, ResourceKind: kind, ResourceName: name, Since: since, Limit: limit,
		Categories: []workspace.AuditCategory{workspace.AuditChange, workspace.AuditSystem},
	})
	if err != nil {
		return nil, domainError(err)
	}
	workspace.FillGitPushers(ctx, s.Pushers, ws.Slug, events)
	return events, nil
}
