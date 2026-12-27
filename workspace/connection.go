package workspace

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

// newConnectionID mints a connection id.
func newConnectionID() string { return uuid.NewString() }

// ConnectionTypeGoogle is the only connection type today: a delegated-user
// Google grant (Sheets scope), created from the same "Sign in with Google"
// flow that pipelines use. The store shape is generic so a second type
// (a database, an HTTP endpoint) needs no migration.
const ConnectionTypeGoogle = "google"

// Connection is a workspace-level authorization to an external system —
// the customer connects Google ONCE, and everything that needs that access
// consumes the connection: DLT pipelines reference it by id instead of
// embedding a refresh token. Deleting the connection kills every consumer,
// which is what a customer expects "disconnect Google" to mean.
//
// (The box query engine was a second consumer once — short-lived access
// tokens minted into DuckFlight's reconcile SQL, the query-time-federation
// PoC — retired 2026-08-27: nobody queried sheets live, pipelines are the
// product. See docs/plans/query-time-federation.md in the platform repo.)
//
// Credentials is plaintext in the domain; the postgres layer encrypts it at
// rest (same Encryptor as pipeline credentials). For Google it is a
// googleConnectionCredentials JSON — the client pair itself stays in
// customer_oauth_clients, exactly as for per-pipeline grants.
//
// Name is the connection's immutable name (the API's "slug"): a lowercase DNS
// label, unique per workspace, which a pipeline's file names it by
// (`connection: <name>`, pipelineconnection.go). DisplayName is what the
// Console shows and renames, unique per workspace as well (migration 000022).
type Connection struct {
	ID           string
	CustomerSlug string
	Type         string
	Name         string
	DisplayName  string
	Status       string
	Config       json.RawMessage
	Credentials  json.RawMessage
	CreatedAt    time.Time
	UpdatedAt    time.Time
	// Version moves on every change (resource_version.go).
	Version int64
}

// googleConnectionCredentials is the credentials JSON for a "google"
// connection. Mirrors the stored shape of a per-pipeline OAuth credential
// (googleOAuthCredential) minus the pipeline-specific wrapper.
type googleConnectionCredentials struct {
	RefreshToken string `json:"refresh_token"`
	Email        string `json:"email,omitempty"`
	// ClientID records which of the customer's OAuth apps minted the token;
	// a refresh token is only refreshable by the client it was issued to.
	ClientID string `json:"client_id,omitempty"`
	// Scopes is what the granting consent actually authorized. It lives with
	// the credential rather than in the non-secret Config because it describes
	// *this token*: the two are minted together and a reconnect replaces both
	// at once, which a separate column would have to remember to do.
	//
	// Empty means "not recorded" — every connection created before scopes were
	// tracked — and must read as unknown, never as "no scopes". Refusing those
	// would break working pipelines to state something we never measured.
	Scopes []string `json:"scopes,omitempty"`
}

// ConnectionStore persists workspace connections. All reads and writes are
// slug-scoped: a caller can never address another workspace's connection.
type ConnectionStore interface {
	// CreateConnection inserts a new connection (credentials encrypted at
	// rest). ErrConnectionAlreadyExists when its name or its display name is
	// taken in the workspace, whatever the type (migrations 000020, 000022).
	CreateConnection(ctx context.Context, c *Connection) error

	// UpdateConnectionDisplayName renames a connection's display name.
	// ErrConnectionNotFound when id does not address a connection in this
	// workspace, ErrConnectionAlreadyExists when another one has it,
	// *ErrVersionConflict when pre names a version it is not at. It returns
	// the version the rename left the connection at.
	UpdateConnectionDisplayName(ctx context.Context, customerSlug, id, displayName string, pre Precondition) (int64, error)

	// ReauthorizeConnection replaces an existing connection's credentials in
	// place and marks it active, keeping its id so every consumer follows the
	// new authorization, and returns the version it left the connection at.
	// ErrConnectionNotFound when id does not address a connection in this
	// workspace, *ErrVersionConflict when pre names a version it is not at.
	ReauthorizeConnection(ctx context.Context, customerSlug, id string, credentials json.RawMessage, pre Precondition) (int64, error)

	// GetConnection returns the connection, or ErrConnectionNotFound when id
	// does not exist or belongs to another workspace.
	GetConnection(ctx context.Context, customerSlug, id string) (*Connection, error)

	// GetConnectionByName returns the connection of that name (its slug), or
	// ErrConnectionNotFound.
	GetConnectionByName(ctx context.Context, customerSlug, name string) (*Connection, error)

	// ListConnections returns the workspace's connections, newest first.
	ListConnections(ctx context.Context, customerSlug string) ([]Connection, error)

	// DeleteConnection removes the connection, or returns ErrConnectionInUse
	// while a live pipeline uses it; an archived one that did keeps the
	// connection's name as its UnresolvedConnection. Deleting one that does
	// not exist is not an error. *ErrVersionConflict when pre names a
	// version it is not at, checked under the lock the delete takes.
	DeleteConnection(ctx context.Context, customerSlug, id string, pre Precondition) error
}

// Connection error sentinels. Beside the others in errors.go in spirit; kept
// here so the whole Connection contract reads in one file.
var (
	// ErrConnectionNotFound means the id does not address a connection in the
	// caller's workspace.
	ErrConnectionNotFound = errors.New("connection not found")

	// ErrConnectionAlreadyExists rejects a duplicate name or display name per
	// workspace, of any type. Reserved for a genuine clash — an explicit one
	// already taken by a DIFFERENT account. Re-authorizing an account that is already
	// connected is a reconnect, not a duplicate, and updates it in place.
	ErrConnectionAlreadyExists = errors.New("a connection with this name already exists")

	// ErrConnectionInUse refuses deleting a connection that pipelines still
	// reference. The Console names the fix: detach or delete those pipelines
	// first.
	ErrConnectionInUse = errors.New("connection is referenced by one or more pipelines")

	// ErrUnsupportedConnectionType guards the type column: the store shape is
	// generic, the flows behind it are not.
	ErrUnsupportedConnectionType = errors.New("unsupported connection type")

	// ErrConnectionGone refuses a pipeline save whose connection was deleted
	// while the save was being written (the foreign key on
	// pipelines.connection_id, migration 000021).
	ErrConnectionGone = errors.New("the connection this pipeline uses was deleted while it was being saved; choose another connection and save again")

	// ErrConnectionsNotConfigured means this deployment has no connection
	// support wired (no store); the Console hides the surface.
	ErrConnectionsNotConfigured = errors.New("connections are not enabled on this server")
)

// ConnectionService owns the connection lifecycle: creating one from a
// redeemed Google grant, listing, and delete-with-in-use-guard.
type ConnectionService struct {
	Connections ConnectionStore
	// GoogleOAuth redeems the one-time grant produced by the consent popup —
	// the same store PipelineService uses. Nil disables Google connections.
	GoogleOAuth GoogleOAuthGrantStore
}

// ConnectionNames is what a create asks a new connection to be called; both
// are optional.
type ConnectionNames struct {
	// DisplayName defaults to the granting account's email.
	DisplayName string
	// Name (the API's slug) defaults to one derived from the display name,
	// made free with -2, -3 …; given, it must be a valid, free label.
	Name string
}

// ErrInvalidName refuses a name that is not a lowercase DNS label, or an
// update that would change one: a field/message violation like
// ErrInvalidTransformation, for the kinds without an error type of their own
// (connections, warehouses).
type ErrInvalidName struct {
	Field string
	Msg   string
}

func (e *ErrInvalidName) Error() string { return e.Msg }

// CreateGoogleConnection redeems a "Sign in with Google" grant into a
// workspace connection. One-time use, tenant-checked — identical trust rules
// to the per-pipeline grant swap. The display name defaults to the granting
// email and the name to one derived from the display name.
//
// Re-authorizing an account that is already connected updates that connection
// in place and returns it, id unchanged. Reconnecting is the fix we tell
// customers to apply whenever a token goes stale — an expired grant, or an
// OAuth app swap, which invalidates every token the previous app minted — so
// an insert-only create makes the documented remedy the one operation that
// cannot succeed: the name defaults to the email, the email is the same
// account, and the duplicate is rejected. Worse, the rejection is unfixable
// from the outside, because the existing connection cannot be deleted while
// pipelines reference it and pipelines cannot be repointed at a connection
// that does not exist yet.
//
// Identity is the granting account, NOT the display name. Matching on name
// would let an explicit name rebind an existing connection to a different
// Google account behind the pipelines already referencing it, and would fork
// a second connection for the same account after a rename.
func (s *ConnectionService) CreateGoogleConnection(ctx context.Context, customerSlug, grantID string, names ConnectionNames) (*Connection, error) {
	grantID = strings.TrimSpace(grantID)
	if err := s.checkGoogleCreate(grantID, names); err != nil {
		return nil, err
	}

	// Read the workspace's connections BEFORE redeeming, so the one dependency
	// that can realistically fail here fails while the grant is still spendable.
	// A grant is consumed atomically and cannot be handed back: every error
	// raised after this point costs the customer another trip through the
	// Google consent screen, so as little as possible is left after it.
	existing, err := s.Connections.ListConnections(ctx, customerSlug)
	if err != nil {
		return nil, fmt.Errorf("list connections: %w", err)
	}
	if names.Name != "" && connectionNameTaken(existing)(names.Name) {
		// Refused before the grant is spent too. Which account the grant is
		// for is known only once it is redeemed, so a reconnect that asks
		// for a name (it would keep its own anyway) is refused the same way:
		// a reconnect sends none.
		return nil, ErrConnectionAlreadyExists
	}

	grant, creds, err := s.redeemGoogleGrant(ctx, customerSlug, grantID)
	if err != nil {
		return nil, err
	}

	// Reconnect: same account, same connection. The name and display name are
	// left alone — the customer re-authorized an account, they did not rename
	// it.
	if prior := findGoogleConnectionByEmail(existing, grant.Email); prior != nil {
		if _, err := s.Connections.ReauthorizeConnection(ctx, customerSlug, prior.ID, creds, Precondition{}); err != nil {
			return nil, err
		}
		return s.savedConnection(ctx, customerSlug, prior.ID)
	}

	c, err := s.createGoogleConnection(ctx, customerSlug, names, grant.Email, creds, existing)
	if err != nil {
		return nil, err
	}
	return s.savedConnection(ctx, customerSlug, c.ID)
}

// savedConnection is a write's answer: the connection as stored, read back
// as GetConnection reads it, so that every write answers with what a read
// then shows. The write is done when it is called; a failed read says so.
func (s *ConnectionService) savedConnection(ctx context.Context, customerSlug, id string) (*Connection, error) {
	c, err := s.Connections.GetConnection(ctx, customerSlug, id)
	if err != nil {
		return nil, fmt.Errorf("connection saved, but reading it back failed: %w", err)
	}
	return c, nil
}

// checkGoogleCreate refuses what can be refused before the grant is spent: a
// malformed name is the caller's to fix without another trip through the
// consent screen.
func (s *ConnectionService) checkGoogleCreate(grantID string, names ConnectionNames) error {
	if s.Connections == nil || s.GoogleOAuth == nil {
		return ErrConnectionsNotConfigured
	}
	if grantID == "" {
		return errors.New("grant_id is required")
	}
	if names.Name != "" && !ValidResourceName(names.Name) {
		return &ErrInvalidName{Field: "slug", Msg: invalidNameMsg("connection", names.Name)}
	}
	if msg := displayNameProblem(names.DisplayName); msg != "" {
		return &ErrInvalidName{Field: displayNameField, Msg: msg}
	}
	return nil
}

// createGoogleConnection stores a new connection for a redeemed grant, named
// as asked or after the display name, which defaults to the email.
func (s *ConnectionService) createGoogleConnection(ctx context.Context, customerSlug string, names ConnectionNames, email string, creds json.RawMessage, existing []Connection) (*Connection, error) {
	display := googleConnectionName(names.DisplayName, email)
	name, msg := newResourceName(names.Name, display, ConnectionTypeGoogle, "connection", connectionNameTaken(existing))
	if msg != "" {
		return nil, &ErrInvalidName{Field: "slug", Msg: msg}
	}
	c := &Connection{
		ID:           newConnectionID(),
		CustomerSlug: customerSlug,
		Type:         ConnectionTypeGoogle,
		Name:         name,
		DisplayName:  display,
		Status:       "active",
		Config:       json.RawMessage(`{}`),
		Credentials:  creds,
	}
	if err := s.Connections.CreateConnection(ctx, c); err != nil {
		return nil, err
	}
	return c, nil
}

// connectionNameTaken reports whether one of conns has the name.
func connectionNameTaken(conns []Connection) func(string) bool {
	return func(name string) bool {
		return slices.ContainsFunc(conns, func(c Connection) bool { return c.Name == name })
	}
}

// redeemGoogleGrant consumes the one-time grant and packs it into the stored
// credential form. Split out of CreateGoogleConnection so the create/reconnect
// decision reads at one level.
func (s *ConnectionService) redeemGoogleGrant(ctx context.Context, customerSlug, grantID string) (*GoogleOAuthGrant, json.RawMessage, error) {
	grant, err := s.GoogleOAuth.ConsumeGoogleOAuthGrant(ctx, grantID, customerSlug)
	if err != nil {
		if errors.Is(err, ErrOAuthGrantNotFound) {
			return nil, nil, ErrOAuthGrantNotFound
		}
		return nil, nil, fmt.Errorf("consume oauth grant: %w", err)
	}

	creds, err := json.Marshal(googleConnectionCredentials{
		RefreshToken: grant.RefreshToken,
		Email:        grant.Email,
		ClientID:     grant.ClientID,
		Scopes:       grant.Scopes,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("build connection credentials: %w", err)
	}
	return grant, creds, nil
}

// googleConnectionName picks a fresh connection's display name: the caller's
// explicit name, else the granting email, else a literal fallback for the
// rare consent that yields no identity.
func googleConnectionName(name, email string) string {
	// Kept as given, as every resource's display name is.
	if name == "" {
		name = email
	}
	if name == "" {
		name = "Google"
	}
	return name
}

// findGoogleConnectionByEmail returns the workspace's existing connection for
// a Google account, or nil. An empty email matches nothing: Google normally
// returns one, but a consent that did not yield an identity must fall through
// to a fresh connection rather than collide with an arbitrary earlier one.
func findGoogleConnectionByEmail(conns []Connection, email string) *Connection {
	email = strings.TrimSpace(email)
	if email == "" {
		return nil
	}
	for i := range conns {
		c := &conns[i]
		if c.Type == ConnectionTypeGoogle && strings.EqualFold(c.GoogleEmail(), email) {
			return c
		}
	}
	return nil
}

// GetConnection returns one connection by id, or with id empty by name (its
// slug).
func (s *ConnectionService) GetConnection(ctx context.Context, customerSlug, id, name string) (*Connection, error) {
	if s.Connections == nil {
		return nil, ErrConnectionsNotConfigured
	}
	if id != "" {
		return s.Connections.GetConnection(ctx, customerSlug, id)
	}
	return s.Connections.GetConnectionByName(ctx, customerSlug, name)
}

// ConnectionUpdateOption adds to what UpdateConnection changes.
type ConnectionUpdateOption func(*connectionUpdate)

type connectionUpdate struct{ googleGrantID string }

// WithGoogleGrant re-authorizes the connection from a "Sign in with Google"
// grant (one-time use), in place: a reconnect of this one connection.
func WithGoogleGrant(grantID string) ConnectionUpdateOption {
	return func(u *connectionUpdate) { u.googleGrantID = strings.TrimSpace(grantID) }
}

// UpdateConnection changes a connection in place: its display name (an
// empty one keeps it) and, WithGoogleGrant, its authorization.
// expectedName, when set, must be the connection's name, which never
// changes: a different one is refused and nothing is saved. pre, when set,
// must be its version (*ErrVersionConflict otherwise), also for an update
// that changes nothing.
//
// A grant is spent last of everything that can be checked without it: the
// version, the type and a display name taken by another connection are
// refused while it is still good. Which account it is for is known only once
// it is redeemed, so a grant for an account another connection holds is
// refused after it is spent (ErrConnectionAlreadyExists: reconnect that one).
// A grant for another account than this connection's re-points it: every
// pipeline using it then reads as that account, which is what an update of
// its credentials asks for.
//
// A grant and a new display name are two writes: when the rename is refused
// after the credentials were replaced (another connection took the display
// name in between), the error is returned and the credentials stay
// replaced, at a new version; read again before retrying the rename.
func (s *ConnectionService) UpdateConnection(ctx context.Context, customerSlug, id, displayName, expectedName string, pre Precondition, opts ...ConnectionUpdateOption) (*Connection, error) {
	if s.Connections == nil {
		return nil, ErrConnectionsNotConfigured
	}
	var u connectionUpdate
	for _, o := range opts {
		o(&u)
	}
	c, err := s.connectionToUpdate(ctx, customerSlug, id, displayName, expectedName, pre)
	if err != nil {
		return nil, err
	}
	// The display name is kept as given, as every resource's is; empty keeps
	// the current one.
	rename := displayName != "" && displayName != c.DisplayName
	if u.googleGrantID != "" {
		if pre, err = s.reauthorize(ctx, c, u.googleGrantID, displayName, rename, pre); err != nil {
			return nil, err
		}
	}
	if !rename {
		if u.googleGrantID == "" {
			return c, nil // nothing written: c is the stored connection
		}
		return s.savedConnection(ctx, customerSlug, id)
	}
	if _, err := s.Connections.UpdateConnectionDisplayName(ctx, customerSlug, id, displayName, pre); err != nil {
		return nil, err
	}
	return s.savedConnection(ctx, customerSlug, id)
}

// reauthorize is UpdateConnection's new authorization: the checks that need
// no grant, then the grant redeemed and stored against pre. It leaves c as
// stored and returns the precondition a rename that follows writes against.
// connectionToUpdate reads the connection an update changes, refusing a
// display name with whitespace around it, a slug change and a stale version,
// before a grant is spent. Only a display name the update sends is checked:
// an update writes the name only when it renames, so a re-authorization
// leaves one saved before the rule as it is.
func (s *ConnectionService) connectionToUpdate(ctx context.Context, customerSlug, id, displayName, expectedName string, pre Precondition) (*Connection, error) {
	if msg := displayNameProblem(displayName); msg != "" {
		return nil, &ErrInvalidName{Field: displayNameField, Msg: msg}
	}
	c, err := s.Connections.GetConnection(ctx, customerSlug, id)
	if err != nil {
		return nil, err
	}
	if expectedName != "" && expectedName != c.Name {
		return nil, &ErrInvalidName{Field: "slug", Msg: nameChangeMsg("connection", c.Name)}
	}
	if err := pre.Check("connection", c.Version); err != nil {
		return nil, err
	}
	return c, nil
}

func (s *ConnectionService) reauthorize(ctx context.Context, c *Connection, grantID, displayName string, rename bool, pre Precondition) (Precondition, error) {
	if c.Type != ConnectionTypeGoogle {
		return pre, &ErrInvalidName{Field: "google_grant_id", Msg: "a Google sign-in can only re-authorize a google connection"}
	}
	if s.GoogleOAuth == nil {
		return pre, ErrConnectionsNotConfigured
	}
	existing, err := s.Connections.ListConnections(ctx, c.CustomerSlug)
	if err != nil {
		return pre, fmt.Errorf("list connections: %w", err)
	}
	if rename && displayNameTaken(existing, c.ID, displayName) {
		return pre, ErrConnectionAlreadyExists
	}
	grant, creds, err := s.redeemGoogleGrant(ctx, c.CustomerSlug, grantID)
	if err != nil {
		return pre, err
	}
	if other := findGoogleConnectionByEmail(existing, grant.Email); other != nil && other.ID != c.ID {
		return pre, ErrConnectionAlreadyExists
	}
	version, err := s.Connections.ReauthorizeConnection(ctx, c.CustomerSlug, c.ID, creds, pre)
	if err != nil {
		return pre, err
	}
	c.Status, c.Credentials, c.Version = "active", creds, version
	return IfVersion(version), nil
}

// ListConnections returns the workspace's connections.
func (s *ConnectionService) ListConnections(ctx context.Context, customerSlug string) ([]Connection, error) {
	if s.Connections == nil {
		return nil, ErrConnectionsNotConfigured
	}
	return s.Connections.ListConnections(ctx, customerSlug)
}

// DeleteConnection removes a connection unless a live pipeline uses it
// (pipelines.connection_id): the store checks and deletes under a lock on the
// connection, so a pipeline attached in the same instant cannot slip past
// (ErrConnectionInUse). An archived pipeline that used it keeps its name as
// its unresolved connection. pre, when set, must be the connection's version
// (*ErrVersionConflict otherwise); a connection already gone is not an error.
func (s *ConnectionService) DeleteConnection(ctx context.Context, customerSlug, id string, pre Precondition) error {
	if s.Connections == nil {
		return ErrConnectionsNotConfigured
	}
	return s.Connections.DeleteConnection(ctx, customerSlug, id, pre)
}

// GoogleEmail reads the granting email out of a google connection's
// credentials, for display. Empty when absent or not a google connection.
func (c *Connection) GoogleEmail() string {
	if c.Type != ConnectionTypeGoogle || isEmptyJSON(c.Credentials) {
		return ""
	}
	var gc googleConnectionCredentials
	if err := json.Unmarshal(c.Credentials, &gc); err != nil {
		return ""
	}
	return gc.Email
}

// GoogleScopes reads the scopes the connection's consent granted. Empty when
// absent (an older connection, minted before scopes were recorded) or not a
// google connection — "unknown", never "none". See HasGoogleScope.
func (c *Connection) GoogleScopes() []string {
	if c.Type != ConnectionTypeGoogle || isEmptyJSON(c.Credentials) {
		return nil
	}
	var gc googleConnectionCredentials
	if err := json.Unmarshal(c.Credentials, &gc); err != nil {
		return nil
	}
	return gc.Scopes
}

// HasGoogleScope reports whether the connection is known NOT to carry a scope.
// It answers true both when the scope is present and when nothing was recorded,
// because the only safe reading of an unrecorded scope set is "we do not know":
// a connection granted before scopes were tracked may well carry it, and a save
// that refused on that basis would break a working pipeline over a measurement
// we never took.
func (c *Connection) HasGoogleScope(scope string) bool {
	scopes := c.GoogleScopes()
	if len(scopes) == 0 {
		return true
	}
	return slices.Contains(scopes, scope)
}

// googleCredentials parses a google connection's credential JSON.
func (c *Connection) googleCredentials() (*googleConnectionCredentials, error) {
	if c.Type != ConnectionTypeGoogle {
		return nil, ErrUnsupportedConnectionType
	}
	var gc googleConnectionCredentials
	if err := json.Unmarshal(c.Credentials, &gc); err != nil {
		return nil, fmt.Errorf("parse google connection credentials: %w", err)
	}
	if gc.RefreshToken == "" {
		return nil, errors.New("google connection has no refresh token")
	}
	return &gc, nil
}

// displayNameTaken reports another connection than id shown as displayName.
func displayNameTaken(conns []Connection, id, displayName string) bool {
	return slices.ContainsFunc(conns, func(o Connection) bool { return o.ID != id && o.DisplayName == displayName })
}
