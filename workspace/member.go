package workspace

import (
	"context"
	"errors"
	"slices"
	"sync"

	"github.com/fairtier/workspace-api/core"
)

// Workspace membership, as the workspace's own identity provider records it.
//
// A workspace has no members table of its own: the people in it are the
// users of its organization in its own Casdoor, which is also the only issuer
// it trusts. Whoever administers that Casdoor — FairTier's control plane for a
// managed workspace, the customer for a self-hosted one — adds and removes
// people there, and the workspace learns of it only by asking. A credential
// that outlives a sign-in (an access token) therefore asks on every use
// rather than believing its own row.

// ErrNotMember means the subject is not an active person of the workspace's
// organization: no such user, a disabled (forbidden) or deleted one, or one
// of another organization.
var ErrNotMember = errors.New("not a member of this workspace")

// ErrMembersUnavailable wraps a failure to ask the member directory. It is
// never a member and never a removal: the request is refused and nothing is
// revoked.
var ErrMembersUnavailable = errors.New("the workspace's member list is unavailable")

// Member is an active person of the workspace.
type Member struct {
	Subject     core.UserID
	Name        string
	DisplayName string
	Email       string
	// Admin is the organization-administrator flag of the workspace's own
	// identity provider (Casdoor's isAdmin on a user of the workspace's
	// organization). It is the only administrative role a workspace defines;
	// see docs/mcp.md § Administering access tokens.
	Admin bool
}

// Label is how the person is shown to someone else: display name, else
// email, else user name.
func (m *Member) Label() string {
	switch {
	case m.DisplayName != "":
		return m.DisplayName
	case m.Email != "":
		return m.Email
	}
	return m.Name
}

// MemberDirectory answers whether a person is still in the workspace.
// casdoor.MemberDirectory implements it against the workspace's own Casdoor.
type MemberDirectory interface {
	// GetMember returns the active member with this subject, or ErrNotMember.
	// Any other error means the directory could not be asked; callers must
	// treat that as "unknown", never as a member and never as a removal.
	GetMember(ctx context.Context, subject core.UserID) (*Member, error)
}

// StaticMemberDirectory is an in-process MemberDirectory for tests (in this
// module and in embedders') and throwaway local runs. Set Members and Err
// before first use; change them afterwards only through Add, Remove and Fail,
// which are safe while requests are being served.
type StaticMemberDirectory struct {
	Members []Member
	// Err, when set, is returned by every lookup (a directory outage).
	Err error

	mu sync.RWMutex
}

var _ MemberDirectory = (*StaticMemberDirectory)(nil)

// GetMember implements MemberDirectory.
func (d *StaticMemberDirectory) GetMember(_ context.Context, subject core.UserID) (*Member, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.Err != nil {
		return nil, d.Err
	}
	for i := range d.Members {
		if d.Members[i].Subject == subject {
			m := d.Members[i]
			return &m, nil
		}
	}
	return nil, ErrNotMember
}

// Add puts a person in the directory.
func (d *StaticMemberDirectory) Add(m Member) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.Members = append(d.Members, m)
}

// Remove takes a person out of the directory.
func (d *StaticMemberDirectory) Remove(subject core.UserID) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.Members = slices.DeleteFunc(d.Members, func(m Member) bool { return m.Subject == subject })
}

// Fail makes every lookup return err; nil ends the outage.
func (d *StaticMemberDirectory) Fail(err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.Err = err
}
