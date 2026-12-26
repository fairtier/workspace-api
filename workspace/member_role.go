package workspace

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/fairtier/workspace-api/core"
)

// Role is what the workspace's member directory says a person is. It is the
// one answer behind every administrator-only action and behind
// MemberService.WhoAmI, so what a client offers and what the server allows
// are the same lookup.
type Role int

const (
	// RoleUnknown: the directory could not be asked (or there is none).
	// Administrator-only actions are refused as unavailable.
	RoleUnknown Role = iota
	// RoleAdmin: an active member the directory marks as an administrator.
	RoleAdmin
	// RoleMember: an active member who is not an administrator.
	RoleMember
	// RoleNone: not an active member (removed, disabled or deleted).
	RoleNone
)

// LookupRole asks dir what subject is. The member is returned with RoleAdmin
// and RoleMember. err is non-nil exactly when the role is RoleUnknown, and
// wraps ErrMembersUnavailable; the directory's own error (its address, its
// answer) goes to logger, never to the caller. A nil dir is RoleUnknown.
func LookupRole(ctx context.Context, dir MemberDirectory, logger *slog.Logger, subject core.UserID) (Role, *Member, error) {
	if dir == nil {
		return RoleUnknown, nil, fmt.Errorf("%w: %w", ErrMembersUnavailable, ErrNoMemberDirectory)
	}
	m, err := dir.GetMember(ctx, subject)
	switch {
	case errors.Is(err, ErrNotMember):
		return RoleNone, nil, nil
	case err != nil:
		if logger != nil {
			logger.ErrorContext(ctx, "ask the workspace's member list", "err", err)
		}
		return RoleUnknown, nil, ErrMembersUnavailable
	case m.Admin:
		return RoleAdmin, m, nil
	default:
		return RoleMember, m, nil
	}
}

// ErrNoMemberDirectory is the cause LookupRole gives, wrapped in
// ErrMembersUnavailable, when the deployment configures no directory at all.
var ErrNoMemberDirectory = errors.New("no member directory is configured")

// requireAdminRole turns a LookupRole answer into an administrator check:
// nil for RoleAdmin, notAdmin for a member or a non-member, the lookup's
// error (ErrMembersUnavailable) when the directory could not be asked.
func requireAdminRole(ctx context.Context, dir MemberDirectory, logger *slog.Logger, subject core.UserID, notAdmin error) error {
	role, _, err := LookupRole(ctx, dir, logger, subject)
	switch role {
	case RoleAdmin:
		return nil
	case RoleUnknown:
		return err
	default:
		return notAdmin
	}
}

// Identity is who the caller is in the workspace (MemberService.WhoAmI).
type Identity struct {
	Subject     core.UserID
	DisplayName string
	Email       string
	Role        Role
	// UnknownReason says why Role is RoleUnknown: "not configured" or
	// "unavailable". Empty otherwise.
	UnknownReason string
}

// MemberService answers who the signed-in person is and what role the
// workspace gives them.
type MemberService struct {
	Workspaces Resolver
	// Members is the same directory the administrator-only actions ask
	// (PipelineService.Members). Nil answers RoleUnknown, "not configured".
	Members MemberDirectory
	Logger  *slog.Logger
}

// WhoAmI returns the caller's identity and role. The name and email come
// from the directory when it lists the caller, else from the sign-in's own
// claims (profile, which may be zero). A directory that cannot be asked is
// RoleUnknown, not an error.
func (s *MemberService) WhoAmI(ctx context.Context, callerID core.UserID, profile core.TokenProfile) (*Identity, error) {
	if _, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID); err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}
	role, m, err := LookupRole(ctx, s.Members, s.Logger, callerID)
	id := &Identity{Subject: callerID, Role: role}
	if m != nil {
		id.DisplayName, id.Email = m.Label(), m.Email
	} else {
		claims := Member{Name: profile.Name, DisplayName: profile.DisplayName, Email: profile.Email}
		id.DisplayName, id.Email = claims.Label(), profile.Email
	}
	if role == RoleUnknown {
		id.UnknownReason = "unavailable"
		if errors.Is(err, ErrNoMemberDirectory) {
			id.UnknownReason = "not configured"
		}
	}
	return id, nil
}
