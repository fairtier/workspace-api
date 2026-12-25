package casdoor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/casdoor/casdoor-go-sdk/casdoorsdk"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// DefaultMemberCacheTTL is how long a member list read from Casdoor is
// believed. It bounds how long a person removed or disabled in Casdoor keeps
// using an access token, as DefaultIntrospectionCacheTTL does for OAuth
// tokens.
const DefaultMemberCacheTTL = 30 * time.Second

// MemberDirectory implements workspace.MemberDirectory over the users of one
// organization in the workspace's own Casdoor.
//
// It reads the whole organization in one call and keeps it for TTL: a
// workspace has a team's worth of people, and one list per TTL costs Casdoor
// less than a lookup per request. A person is a member while their user
// exists in Org and is neither forbidden nor deleted.
//
// The credential must be one Casdoor lets read users (an untagged
// application of the workspace's Casdoor; a "dcr"-tagged one reaches only the
// OAuth endpoints). On a box that is the pair workspace-api already holds for
// Casdoor's admin API (WORKSPACE_OIDC_CLIENT_ID/_SECRET).
type MemberDirectory struct {
	// Endpoint is the Casdoor base URL this process dials (an in-cluster
	// address on a box).
	Endpoint     string
	ClientID     string
	ClientSecret string
	// Org is the workspace's Casdoor organization.
	Org string
	// TTL overrides DefaultMemberCacheTTL; negative disables caching.
	TTL time.Duration

	// Client defaults to the package's traced client.
	Client *http.Client

	// list and now are seams for tests; nil asks Casdoor and uses time.Now.
	list func(context.Context) ([]*casdoorsdk.User, error)
	now  func() time.Time

	mu      sync.Mutex
	members map[core.UserID]workspace.Member
	until   time.Time
	// failed and failedUntil remember a failed read briefly, so an outage
	// costs one Casdoor timeout per memberFailureTTL rather than one per
	// waiting request, one after another.
	failed      error
	failedUntil time.Time
}

var _ workspace.MemberDirectory = (*MemberDirectory)(nil)

// GetMember implements workspace.MemberDirectory.
func (d *MemberDirectory) GetMember(ctx context.Context, subject core.UserID) (*workspace.Member, error) {
	if subject == "" {
		return nil, workspace.ErrNotMember
	}
	members, err := d.snapshot(ctx)
	if err != nil {
		return nil, err
	}
	m, ok := members[subject]
	if !ok {
		return nil, workspace.ErrNotMember
	}
	return &m, nil
}

// snapshot returns the cached member list, reading it again once it is
// older than TTL. A failed read is not cached and not papered over with the
// previous list: the caller gets the error and refuses the request.
func (d *MemberDirectory) snapshot(ctx context.Context) (map[core.UserID]workspace.Member, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	now := d.clock()
	if d.members != nil && now.Before(d.until) {
		return d.members, nil
	}
	// Detached from the request that happened to trigger the read: others
	// wait on the same read, and one caller hanging up must not fail theirs.
	fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), memberFetchTimeout)
	defer cancel()
	if d.failed != nil && now.Before(d.failedUntil) {
		return nil, d.failed
	}
	users, err := d.fetch(fetchCtx)
	if err == nil {
		err = checkOrganization(d.Org, users)
	}
	if err != nil {
		d.failed = fmt.Errorf("casdoor: list members of %q: %w", d.Org, err)
		d.failedUntil = d.clock().Add(memberFailureTTL)
		return nil, d.failed
	}
	d.failed = nil
	d.members = membersOf(d.Org, users)
	if d.ttl() >= 0 {
		d.until = now.Add(d.ttl())
	} else {
		d.until = now
	}
	return d.members, nil
}

// memberFailureTTL is how long a failed read is answered from memory.
const memberFailureTTL = 2 * time.Second

// checkOrganization refuses an answer that does not look like the
// organization's user list. An organization always has someone in it (at
// least the user it was seeded with), so an answer with no user of Org — empty,
// or only other organizations' users — is far likelier a wrong organization,
// credential or Casdoor behaviour than a workspace with nobody in it, and
// believing it would revoke every token of the workspace. Users are counted
// before the forbidden and deleted ones are dropped, so an organization whose
// people are all disabled still reads as such.
func checkOrganization(org string, users []*casdoorsdk.User) error {
	for _, u := range users {
		if u != nil && u.Owner == org {
			return nil
		}
	}
	return fmt.Errorf("the answer lists no user of organization %q (%d users of others)", org, len(users))
}

// memberFetchTimeout bounds one read of the member list. Requests that need
// it wait for it, so it is short.
const memberFetchTimeout = 5 * time.Second

// fetch reads the organization's users: GET /api/get-users?owner=<org>,
// authenticated as the application (HTTP basic with its client pair, which
// Casdoor accepts on every /api path). Not through the SDK, whose client
// takes no context and sets no timeout.
func (d *MemberDirectory) fetch(ctx context.Context) ([]*casdoorsdk.User, error) {
	if d.list != nil {
		return d.list(ctx)
	}
	if d.Endpoint == "" || d.ClientID == "" || d.ClientSecret == "" || d.Org == "" {
		return nil, errors.New("member directory is not configured (Casdoor endpoint, client pair and organization)")
	}
	return d.getUsers(ctx)
}

func (d *MemberDirectory) getUsers(ctx context.Context) ([]*casdoorsdk.User, error) {
	u := strings.TrimSuffix(d.Endpoint, "/") + "/api/get-users?" + url.Values{"owner": {d.Org}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	req.SetBasicAuth(d.ClientID, d.ClientSecret)
	client := d.Client
	if client == nil {
		client = tracedClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("get-users: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxUsersResponse+1))
	if err != nil {
		return nil, fmt.Errorf("read get-users response: %w", err)
	}
	if len(body) > maxUsersResponse {
		return nil, fmt.Errorf("get-users response is larger than %d bytes", maxUsersResponse)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("get-users returned HTTP %d: %s", resp.StatusCode, oneLine(body))
	}
	return parseUsers(body)
}

// maxUsersResponse caps the member list read. A masked Casdoor user is a few
// kilobytes of JSON; this is room for thousands.
const maxUsersResponse = 16 << 20

// parseUsers reads Casdoor's answer: the usual {"status", "msg", "data"}
// envelope, where an error also comes back as HTTP 200 with status "error".
// A bare array (what some Casdoor versions send for an unpaginated list) is
// accepted too.
func parseUsers(body []byte) ([]*casdoorsdk.User, error) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		var users []*casdoorsdk.User
		if err := json.Unmarshal(trimmed, &users); err != nil {
			return nil, fmt.Errorf("decode get-users response: %w", err)
		}
		return users, nil
	}
	var r struct {
		Status string             `json:"status"`
		Msg    string             `json:"msg"`
		Data   []*casdoorsdk.User `json:"data"`
	}
	if err := json.Unmarshal(trimmed, &r); err != nil {
		return nil, fmt.Errorf("decode get-users response: %w", err)
	}
	if r.Status != "ok" {
		return nil, fmt.Errorf("get-users: status %q: %s", r.Status, oneLine([]byte(r.Msg)))
	}
	return r.Data, nil
}

// membersOf indexes the active users of org by every subject a token of
// theirs can carry: the user's ID (what Casdoor puts in sub) and the
// owner-qualified "<org>/<name>" form.
func membersOf(org string, users []*casdoorsdk.User) map[core.UserID]workspace.Member {
	out := make(map[core.UserID]workspace.Member, 2*len(users))
	for _, u := range users {
		if u == nil || u.Owner != org || u.IsForbidden || u.IsDeleted || u.Name == "" {
			continue
		}
		m := workspace.Member{
			Name:        u.Name,
			DisplayName: strings.TrimSpace(u.DisplayName),
			Email:       u.Email,
			Admin:       u.IsAdmin,
		}
		if u.Id != "" {
			m.Subject = core.UserID(u.Id)
			out[m.Subject] = m
		}
		qualified := core.UserID(u.Owner + "/" + u.Name)
		if m.Subject == "" {
			m.Subject = qualified
		}
		out[qualified] = m
	}
	return out
}

func (d *MemberDirectory) clock() time.Time {
	if d.now != nil {
		return d.now()
	}
	return time.Now()
}

func (d *MemberDirectory) ttl() time.Duration {
	if d.TTL == 0 {
		return DefaultMemberCacheTTL
	}
	return d.TTL
}
