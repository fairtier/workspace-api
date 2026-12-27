package workspace

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/fairtier/workspace-api/core"
)

// ErrLakekeeperUsersUnavailable means this deployment cannot manage service
// accounts because its Casdoor admin credential (WORKSPACE_OIDC_CLIENT_ID /
// _SECRET) is missing. Distinct from ErrCustomerNotProvisioned on purpose: the
// customer *is* provisioned, so reporting "customer not provisioned" would
// send an operator looking at the wrong thing. Without this the whole surface
// failed as an opaque CodeInternal carrying whatever the Casdoor SDK said —
// the shape warnMissingOptionalConfig already warns about at boot, now typed
// at the feature boundary too.
var ErrLakekeeperUsersUnavailable = errors.New("service account management is not available for this workspace")

// ErrServiceAccountNotAdmin refuses a change to a service account (add,
// update, remove, rotate) to a caller who does not administer the
// workspace: an account's credentials, an admin-role one's included, are
// handed to whoever makes or rotates it.
var ErrServiceAccountNotAdmin = errors.New("only a workspace administrator can add, change, remove or rotate a catalog service account")

// LakekeeperUserService orchestrates user management across Casdoor and Lakekeeper.
type LakekeeperUserService struct {
	Workspaces  Resolver
	CasdoorApps CasdoorAppManager
	// CasdoorAppsFor, when set, resolves the app manager per workspace: VM
	// boxes run their own Casdoor (Workspace.CasdoorIssuer), so their
	// service-account apps must be created there, not centrally. Falls back
	// to CasdoorApps when nil or when it returns nil.
	CasdoorAppsFor func(ws *Workspace) CasdoorAppManager
	Lakekeeper     LakekeeperClient
	Tokens         TokenProvider
	Audiences      AudienceUpdater
	// Members says who administers the workspace (LookupRole): only an
	// administrator adds, updates, removes or rotates a service account.
	// Nil refuses every change as unavailable; reads need no role.
	Members MemberDirectory
	Logger  *slog.Logger

	// writes serializes UpdateUser, RotateUserSecret and RemoveUser: their
	// version is checked against a read of Casdoor and Lakekeeper, which no
	// write here can make conditional, so two of them interleaving could
	// leave an account with no role, or one the other removed (one process
	// serves a workspace).
	writes sync.Mutex
}

// checkAvailable reports whether this deployment can serve service-account
// management for ws at all, before any of it is attempted. Both conditions are
// operator-side configuration, never caller error, so they answer
// FailedPrecondition rather than surfacing as an Internal from three layers
// down.
func (s *LakekeeperUserService) checkAvailable(ws *Workspace) error {
	if ws.LakekeeperURL == "" {
		return ErrCustomerNotProvisioned
	}
	// Every path below mints or reads a Casdoor app through the admin API,
	// which is exactly what this pair authenticates.
	if ws.OIDCClientID == "" || ws.OIDCClientSecret == "" {
		return ErrLakekeeperUsersUnavailable
	}
	return nil
}

// casdoorAppsFor picks the Casdoor app manager for a customer (box-local on
// VM substrate, central otherwise).
func (s *LakekeeperUserService) casdoorAppsFor(ws *Workspace) CasdoorAppManager {
	if s.CasdoorAppsFor != nil {
		if m := s.CasdoorAppsFor(ws); m != nil {
			return m
		}
	}
	return s.CasdoorApps
}

// LakekeeperUserResult is returned from AddUser and ListUsers.
type LakekeeperUserResult struct {
	ID           string // Casdoor app name (e.g. "lk-acme-jane-doe")
	Name         string
	Role         string
	Warehouse    string // Lakekeeper warehouse the user has access to
	ClientID     string
	ClientSecret string // Only set on AddUser and RotateUserSecret
	// Version is derived from the account's state (lakekeeperUserVersion).
	Version int64
}

// lakekeeperUserVersion is a service account's version. Its state lives in
// Casdoor (the app, its client and its secret) and Lakekeeper (the role),
// which keep no revision of it, so the version is derived from that state
// rather than counted: it moves whenever the role, the warehouse, the client
// or its secret changes, through any client, and an account changed and
// changed back is at its old version again (which is the state the caller
// read). Never 0, which a warehouse uses for "none".
//
// The secret enters only as an HMAC keyed with the workspace's own Casdoor
// admin secret (secretDigest), so a version, which any member may read,
// cannot be used to test guesses of a service account's secret.
func lakekeeperUserVersion(r LakekeeperUserResult, digest string) int64 {
	h := sha256.Sum256([]byte(strings.Join([]string{"lakekeeper-user-v2", r.ID, r.Role, r.Warehouse, r.ClientID, digest}, "\x00")))
	return int64(binary.BigEndian.Uint64(h[:8])>>1) | 1
}

// secretDigest is a client secret's input to the version: keyed with the
// workspace's admin secret, never the secret itself.
func secretDigest(ws *Workspace, clientSecret string) string {
	m := hmac.New(sha256.New, []byte(ws.OIDCClientSecret))
	m.Write([]byte(clientSecret))
	return hex.EncodeToString(m.Sum(nil))
}

// userNameRE is a service account's name: a DNS-1123 label. The name is
// the tail of its Casdoor application's name and of its catalog principal,
// and a label is what every one of those, and any tool the account's
// credentials end up in, takes without escaping.
var userNameRE = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)

// maxAppNameLen is the longest application name Casdoor stores (its
// varchar(100) primary key).
const maxAppNameLen = 100

// validateUserName refuses a name AddUser could not keep as it is.
func validateUserName(slug, name string) error {
	if !userNameRE.MatchString(name) {
		return &ErrInvalidName{Field: "name", Msg: "name must be a DNS label: lowercase letters, digits and hyphens, starting and ending with a letter or digit, at most 63 characters"}
	}
	if !SlugHoldsServiceAccounts(slug) {
		return &ErrInvalidName{Field: "name", Msg: `this workspace's slug has "org" as a hyphen-separated word, so the identity provider cannot hold its service accounts under their own names`}
	}
	if strings.Contains(appName(slug, name), casdoorSharedOrgMarker) {
		return &ErrInvalidName{Field: "name", Msg: `name must not contain "-org-" (the identity provider reads such a name as another application's)`}
	}
	if n := len(appName(slug, name)); n > maxAppNameLen {
		msg := "name is too long for this workspace"
		if room := len(name) - (n - maxAppNameLen); room > 0 {
			msg += fmt.Sprintf(": at most %d characters", room)
		}
		return &ErrInvalidName{Field: "name", Msg: msg}
	}
	return nil
}

// SlugHoldsServiceAccounts reports whether a workspace with this slug can
// have catalog service accounts at all: not when the slug has "org" as a
// hyphen-separated word ("org", "my-org", "a-org-b"), since every
// application name "lk-<slug>-<name>" then contains "-org-", which Casdoor
// 4.29 reads as another application's (inAccountNamespace).
func SlugHoldsServiceAccounts(slug string) bool {
	return !strings.Contains("lk-"+slug+"-", casdoorSharedOrgMarker)
}

// ErrServiceAccountNameTaken refuses AddUser of a name the identity
// provider already holds: application names are global there, so the
// holder may be this workspace or another one sharing it, and the error
// does not say which.
var ErrServiceAccountNameTaken = fmt.Errorf("%w: this name is taken, choose another", core.ErrUserAlreadyExists)

// newClientSecret is a fresh client secret: 32 random bytes, hex (64
// characters, within Casdoor's 100).
func newClientSecret() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate client secret: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// appName returns the Casdoor application name for a data platform user.
func appName(slug, userName string) string {
	return "lk-" + slug + "-" + userName
}

// displayName strips the "lk-{slug}-" prefix from a Casdoor app name
// to recover the user-friendly name that was originally passed to AddUser.
func displayName(slug, casdoorAppName string) string {
	prefix := "lk-" + slug + "-"
	if after, ok := strings.CutPrefix(casdoorAppName, prefix); ok {
		return after
	}
	return casdoorAppName
}

// serviceAccountTagPrefix starts the tag AddUser puts on every application
// it creates; the workspace's slug follows (serviceAccountTag).
const serviceAccountTagPrefix = "workspace:"

// serviceAccountTag is the tag that makes an application one of slug's
// service accounts.
func serviceAccountTag(slug string) string { return serviceAccountTagPrefix + slug }

// inAccountNamespace reports whether casdoorAppName is in the workspace's
// "lk-<slug>-" namespace with a non-empty user name: the shape of every name
// AddUser makes. It is a cheap first refusal, never the boundary on its own:
// slugs may contain "-", so for workspace "acme" the namespace also holds
// "lk-acme-x-bob", workspace "acme-x"'s account for Bob.
//
// A name containing "-org-" is never in it: Casdoor 4.29 reads such a name
// as "<application>-org-<organization>" and answers a get with the
// application named by the first part, so it cannot be read, rotated or
// tagged as itself.
func inAccountNamespace(slug, casdoorAppName string) bool {
	name, ok := strings.CutPrefix(casdoorAppName, "lk-"+slug+"-")
	return ok && name != "" && !strings.Contains(casdoorAppName, casdoorSharedOrgMarker)
}

// casdoorSharedOrgMarker is what Casdoor splits an application name on
// (inAccountNamespace).
const casdoorSharedOrgMarker = "-org-"

// workspaceTags is the service-account tags app carries: its own workspace's
// and any other's.
func workspaceTags(app core.CasdoorApp) []string {
	var tags []string
	for _, t := range app.Tags {
		if strings.HasPrefix(t, serviceAccountTagPrefix) {
			tags = append(tags, t)
		}
	}
	return tags
}

// isDataPlatformApp reports whether app is one of ws's service accounts: in
// the workspace's name namespace (inAccountNamespace), in its Casdoor
// organization, and tagged with its slug (serviceAccountTag) and no other
// workspace's. It is what ListUsers and GetUser show, and the authorization
// boundary for every change (each reads the account through list first) and
// above all RemoveUser: Casdoor deletes an application by its owner, name and
// organization and looks at no tag, so within one organization (several
// workspaces sharing a Casdoor) the name alone would reach another
// workspace's account.
func isDataPlatformApp(ws *Workspace, app core.CasdoorApp) bool {
	if !inAccountNamespace(ws.Slug, app.Name) || app.Organization != ws.CasdoorOrg {
		return false
	}
	tags := workspaceTags(app)
	return len(tags) == 1 && tags[0] == serviceAccountTag(ws.Slug)
}

// isUntaggedAccount reports whether app is one ConvergeWorkspaceTags claims
// for ws: in its namespace and organization and carrying no workspace's tag
// at all (made before AddUser tagged them).
func isUntaggedAccount(ws *Workspace, app core.CasdoorApp) bool {
	return inAccountNamespace(ws.Slug, app.Name) && app.Organization == ws.CasdoorOrg && len(workspaceTags(app)) == 0
}

// lakekeeperID returns the Lakekeeper principal ID for a Casdoor application.
// Casdoor client_credentials JWT has sub = "admin/<app_name>".
func lakekeeperID(appName string) string {
	return "oidc~admin/" + appName
}

// AddUser creates a per-user Casdoor application and registers it in Lakekeeper with the given role on the specified warehouse.
func (s *LakekeeperUserService) AddUser(ctx context.Context, callerID core.UserID, name, role, warehouseName string) (*LakekeeperUserResult, error) {
	ws, err := s.adminWorkspace(ctx, callerID)
	if err != nil {
		return nil, err
	}
	if err := validateRole(role); err != nil {
		return nil, err
	}
	if err := validateUserName(ws.Slug, name); err != nil {
		return nil, err
	}

	org := ws.CasdoorOrg
	an := appName(ws.Slug, name)

	app, err := s.addApp(ctx, ws, an)
	if err != nil {
		return nil, err
	}

	// Compensate: delete the Casdoor app if any Lakekeeper step fails.
	cleanup := func() {
		if err := s.casdoorAppsFor(ws).DeleteApp(ctx, org, an); err != nil {
			s.Logger.ErrorContext(ctx, "failed to clean up Casdoor app after Lakekeeper error", "app", an, "error", err)
		}
	}

	token, err := s.Tokens.GetClientToken(ctx, ws.CasdoorIssuer, ws.OIDCClientID, ws.OIDCClientSecret)
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("get lakekeeper token: %w", err)
	}

	lkID := lakekeeperID(an)

	if err := s.registerLakekeeperUser(ctx, ws, token, lkID, name, role, warehouseName); err != nil {
		cleanup()
		return nil, err
	}

	if err := s.syncAudiences(ctx, ws); err != nil {
		// Clean up both the Lakekeeper user and the Casdoor app.
		if delErr := s.Lakekeeper.DeleteUser(ctx, ws.LakekeeperServiceURL(), token, lkID); delErr != nil {
			s.Logger.ErrorContext(ctx, "failed to clean up Lakekeeper user after audience sync error", "user", lkID, "error", delErr)
		}
		cleanup()
		return nil, fmt.Errorf("sync audiences: %w", err)
	}

	res := &LakekeeperUserResult{
		ID:           an,
		Name:         name,
		Role:         role,
		Warehouse:    warehouseName,
		ClientID:     app.ClientID,
		ClientSecret: app.ClientSecret,
	}
	res.Version = lakekeeperUserVersion(*res, secretDigest(ws, app.ClientSecret))
	return res, nil
}

// addApp creates the account's application. A name the identity provider
// holds is ErrServiceAccountNameTaken, with nothing of the holder in it: it
// may be another workspace's.
func (s *LakekeeperUserService) addApp(ctx context.Context, ws *Workspace, an string) (*core.CasdoorApp, error) {
	app, err := s.casdoorAppsFor(ws).AddApp(ctx, ws.CasdoorOrg, an, serviceAccountTag(ws.Slug))
	switch {
	case errors.Is(err, core.ErrUserAlreadyExists):
		return nil, ErrServiceAccountNameTaken
	case err != nil:
		return nil, fmt.Errorf("casdoor add app: %w", err)
	}
	return app, nil
}

// registerLakekeeperUser creates the Lakekeeper user and assigns it the given
// role on the named warehouse. On failure the caller is responsible for cleanup.
func (s *LakekeeperUserService) registerLakekeeperUser(ctx context.Context, ws *Workspace, token, lkID, name, role, warehouseName string) error {
	serviceURL := ws.LakekeeperServiceURL()

	if err := s.Lakekeeper.CreateUser(ctx, serviceURL, token, lkID, name); err != nil {
		return fmt.Errorf("lakekeeper create user: %w", err)
	}

	warehouseID, err := s.Lakekeeper.GetWarehouseID(ctx, serviceURL, token, warehouseName)
	if err != nil {
		return fmt.Errorf("get warehouse ID: %w", err)
	}

	if err := s.Lakekeeper.AssignWarehouseRole(ctx, serviceURL, token, warehouseID, lkID, role); err != nil {
		return fmt.Errorf("assign warehouse role: %w", err)
	}

	return nil
}

// RemoveUser removes a user from Lakekeeper and Casdoor.
// Removes warehouse roles across all warehouses to ensure full cleanup.
// The account is read first, with or without pre: Casdoor deletes by name
// and organization alone, so only an application isDataPlatformApp accepts
// may reach the delete (core.ErrUserNotFound otherwise, also for one that is
// gone). pre, when set, must be the account's version (*ErrVersionConflict
// otherwise).
func (s *LakekeeperUserService) RemoveUser(ctx context.Context, callerID core.UserID, userID string, pre Precondition) error {
	ws, err := s.userWorkspace(ctx, callerID, userID)
	if err != nil {
		return err
	}
	s.writes.Lock()
	defer s.writes.Unlock()
	// The guard read is strict (a role that cannot be read fails it) only
	// when pre is checked against the version: the guard itself needs only
	// the application.
	if pre.Set() {
		if _, err := s.userAt(ctx, ws, userID, pre); err != nil {
			return err
		}
	} else if _, err := s.find(ctx, ws, userID, "", false); err != nil {
		return err
	}

	token, err := s.Tokens.GetClientToken(ctx, ws.CasdoorIssuer, ws.OIDCClientID, ws.OIDCClientSecret)
	if err != nil {
		return fmt.Errorf("get lakekeeper token: %w", err)
	}

	lkID := lakekeeperID(userID)

	if err := s.removeWarehouseRoles(ctx, ws, token, lkID); err != nil {
		return err
	}

	if err := s.Lakekeeper.DeleteUser(ctx, ws.LakekeeperServiceURL(), token, lkID); err != nil {
		return fmt.Errorf("lakekeeper delete user: %w", err)
	}

	org := ws.CasdoorOrg
	if err := s.casdoorAppsFor(ws).DeleteApp(ctx, org, userID); err != nil {
		return fmt.Errorf("casdoor delete app: %w", err)
	}

	// Best-effort audience sync — the user is already deleted, so don't fail
	// the whole operation. The audience list will be corrected on next add/remove.
	if err := s.syncAudiences(ctx, ws); err != nil {
		s.Logger.ErrorContext(ctx, "failed to sync audiences after user removal", "customer", ws.Slug, "error", err)
	}

	return nil
}

// removeWarehouseRoles strips the principal's role from every warehouse,
// ensuring full cleanup before the principal itself is deleted.
func (s *LakekeeperUserService) removeWarehouseRoles(ctx context.Context, ws *Workspace, token, lkID string) error {
	warehouses, err := s.Lakekeeper.ListWarehouses(ctx, ws.LakekeeperServiceURL(), token)
	if err != nil {
		return fmt.Errorf("list warehouses: %w", err)
	}

	for _, w := range warehouses {
		if err := s.Lakekeeper.RemoveWarehouseRole(ctx, ws.LakekeeperServiceURL(), token, w.ID, lkID); err != nil {
			return fmt.Errorf("remove warehouse role for %s: %w", w.Name, err)
		}
	}
	return nil
}

// ListUsers returns all data platform users for the caller's ws,
// including their roles on the default warehouse.
func (s *LakekeeperUserService) ListUsers(ctx context.Context, callerID core.UserID) ([]LakekeeperUserResult, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}

	if err := s.checkAvailable(ws); err != nil {
		return nil, err
	}

	return s.list(ctx, ws, false)
}

// list is the workspace's service accounts: its applications that
// isDataPlatformApp accepts (namespace, organization and tag), the one
// predicate the reads and the write guard share. strict fails when a role cannot
// be read, rather than showing the account without one: what a version is
// derived from must be what is there.
func (s *LakekeeperUserService) list(ctx context.Context, ws *Workspace, strict bool) ([]LakekeeperUserResult, error) {
	apps, err := s.casdoorAppsFor(ws).ListApps(ctx, ws.CasdoorOrg)
	if err != nil {
		return nil, fmt.Errorf("list casdoor apps: %w", err)
	}

	// Build maps of Lakekeeper principal ID → role and → warehouse name from
	// warehouse assignments.
	roleByPrincipal := make(map[string]string)
	warehouseByPrincipal := make(map[string]string)

	if err := s.fillWarehouseAssignments(ctx, ws, roleByPrincipal, warehouseByPrincipal, strict); err != nil {
		return nil, err
	}

	results := make([]LakekeeperUserResult, 0, len(apps))
	for _, a := range apps {
		// Only the workspace's own accounts: the organization also holds
		// the box's client-credentials applications (DuckFlight, the
		// worker, Rill, ...), which are not service accounts and whose
		// client ids are not for members to see.
		if !isDataPlatformApp(ws, a) {
			continue
		}
		principalID := lakekeeperID(a.Name)
		r := LakekeeperUserResult{
			ID:        a.Name,
			Name:      displayName(ws.Slug, a.Name),
			Role:      roleByPrincipal[principalID],
			Warehouse: warehouseByPrincipal[principalID],
			ClientID:  a.ClientID,
		}
		r.Version = lakekeeperUserVersion(r, secretDigest(ws, a.ClientSecret))
		results = append(results, r)
	}
	return results, nil
}

// lakekeeperUserKind is a service account's kind in a version conflict.
const lakekeeperUserKind = "lakekeeper_user"

// user is one service account of ws, by id or with id empty by name.
func (s *LakekeeperUserService) user(ctx context.Context, ws *Workspace, id, name string) (*LakekeeperUserResult, error) {
	return s.find(ctx, ws, id, name, true)
}

// find is user, with list's strict.
func (s *LakekeeperUserService) find(ctx context.Context, ws *Workspace, id, name string, strict bool) (*LakekeeperUserResult, error) {
	users, err := s.list(ctx, ws, strict)
	if err != nil {
		return nil, err
	}
	for i := range users {
		u := &users[i]
		if (id != "" && u.ID == id) || (id == "" && u.Name == name) {
			return u, nil
		}
	}
	return nil, core.ErrUserNotFound
}

// usersWorkspace is the caller's workspace, when it manages service
// accounts.
func (s *LakekeeperUserService) usersWorkspace(ctx context.Context, callerID core.UserID) (*Workspace, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}
	if err := s.checkAvailable(ws); err != nil {
		return nil, err
	}
	return ws, nil
}

// adminWorkspace is usersWorkspace for a change, which only a workspace
// administrator may make (ErrServiceAccountNotAdmin otherwise, or
// ErrMembersUnavailable when the directory cannot say).
func (s *LakekeeperUserService) adminWorkspace(ctx context.Context, callerID core.UserID) (*Workspace, error) {
	ws, err := s.usersWorkspace(ctx, callerID)
	if err != nil {
		return nil, err
	}
	if err := requireAdminRole(ctx, s.Members, s.Logger, callerID, ErrServiceAccountNotAdmin); err != nil {
		return nil, err
	}
	return ws, nil
}

// userWorkspace is adminWorkspace for a change to userID, refused with
// core.ErrUserNotFound when the name is not in the workspace's namespace,
// before anything is read. The change itself must still read the account
// (userAt), which is where its organization and tag are checked.
func (s *LakekeeperUserService) userWorkspace(ctx context.Context, callerID core.UserID, userID string) (*Workspace, error) {
	ws, err := s.adminWorkspace(ctx, callerID)
	if err != nil {
		return nil, err
	}
	if !inAccountNamespace(ws.Slug, userID) {
		return nil, core.ErrUserNotFound
	}
	return ws, nil
}

// userAt is the account with that id, refused unless it is at pre.
func (s *LakekeeperUserService) userAt(ctx context.Context, ws *Workspace, userID string, pre Precondition) (*LakekeeperUserResult, error) {
	u, err := s.user(ctx, ws, userID, "")
	if err != nil {
		return nil, err
	}
	if err := pre.Check(lakekeeperUserKind, u.Version); err != nil {
		return nil, err
	}
	return u, nil
}

// GetUser returns one service account, by id or with id empty by the name
// it was added under.
func (s *LakekeeperUserService) GetUser(ctx context.Context, callerID core.UserID, id, name string) (*LakekeeperUserResult, error) {
	ws, err := s.usersWorkspace(ctx, callerID)
	if err != nil {
		return nil, err
	}
	return s.user(ctx, ws, id, name)
}

// UpdateUser changes a service account's role and the warehouse it holds it
// on, in place: the role is assigned on the target warehouse and taken off
// every other, so the account ends with exactly that one role. An empty role
// or warehouse keeps the current one. Its Casdoor app and client stay, so
// its credentials keep working. pre, when set, must be its version
// (*ErrVersionConflict otherwise), also for an update that changes nothing.
//
// The two systems share no transaction: an update that fails half-way (the
// role on the new warehouse given, the old one not yet taken) leaves the
// account with both, and its read shows one of them (the default
// warehouse's first). Sending the update again finishes it: the role is
// always assigned and every other warehouse's taken, also when the read
// already shows the target, so a role left behind elsewhere goes.
func (s *LakekeeperUserService) UpdateUser(ctx context.Context, callerID core.UserID, userID, role, warehouseName string, pre Precondition) (*LakekeeperUserResult, error) {
	ws, err := s.userWorkspace(ctx, callerID, userID)
	if err != nil {
		return nil, err
	}
	if role != "" {
		if err := validateRole(role); err != nil {
			return nil, err
		}
	}
	s.writes.Lock()
	defer s.writes.Unlock()
	cur, err := s.userAt(ctx, ws, userID, pre)
	if err != nil {
		return nil, err
	}
	role, warehouseName = cmp.Or(role, cur.Role), cmp.Or(warehouseName, cur.Warehouse)
	if role == "" {
		return nil, ErrInvalidRole
	}
	if warehouseName == "" {
		return nil, ErrWarehouseNotFound
	}
	if err := s.moveRole(ctx, ws, lakekeeperID(userID), role, warehouseName); err != nil {
		return nil, err
	}
	return s.user(ctx, ws, userID, "")
}

// RotateUserSecret replaces a service account's client secret in place
// with a new one generated here, and returns the account with it (the only
// time the new secret is shown). Casdoor keeps one secret per application,
// so the old one stops working the moment the new one is stored: there is
// no overlap. Access tokens already issued with the old one stay valid
// until they expire (core.ServiceAccountTokenHours; Lakekeeper checks a
// token's signature, not Casdoor).
// The id, client id, role and warehouse stay; the version moves. pre must
// be its version (*ErrVersionConflict otherwise), so two people rotating at
// once cannot both be shown a secret only one of them holds.
func (s *LakekeeperUserService) RotateUserSecret(ctx context.Context, callerID core.UserID, userID string, pre Precondition) (*LakekeeperUserResult, error) {
	ws, err := s.userWorkspace(ctx, callerID, userID)
	if err != nil {
		return nil, err
	}
	s.writes.Lock()
	defer s.writes.Unlock()
	u, err := s.userAt(ctx, ws, userID, pre)
	if err != nil {
		return nil, err
	}
	secret, err := newClientSecret()
	if err != nil {
		return nil, err
	}
	if err := s.casdoorAppsFor(ws).SetAppSecret(ctx, ws.CasdoorOrg, userID, secret); err != nil {
		return nil, fmt.Errorf("casdoor set client secret: %w", err)
	}
	// The state is known (only the secret changed, under the lock): no read
	// that could fail after the old secret is gone and lose the new one.
	u.ClientSecret = secret
	u.Version = lakekeeperUserVersion(*u, secretDigest(ws, secret))
	return u, nil
}

// ConvergeTokenLifetimes gives every service account of ws whose tokens
// live other than core.ServiceAccountTokenHours that lifetime, writing only
// that column of its application, and returns how many it changed. Accounts
// made before the lifetime was shortened issued week-long tokens; nothing
// else about them changes (their client, secret, role and version stay).
// Idempotent: a second pass changes nothing.
func (s *LakekeeperUserService) ConvergeTokenLifetimes(ctx context.Context, ws *Workspace) (int, error) {
	if err := s.checkAvailable(ws); err != nil {
		return 0, err
	}
	apps, err := s.casdoorAppsFor(ws).ListApps(ctx, ws.CasdoorOrg)
	if err != nil {
		return 0, fmt.Errorf("list casdoor apps: %w", err)
	}
	changed := 0
	var errs []error
	for _, a := range apps {
		if !isDataPlatformApp(ws, a) || a.TokenLifetimeHours == core.ServiceAccountTokenHours {
			continue
		}
		// Under the lock of the account writes, so no rotation of this
		// process runs between its read and its write.
		s.writes.Lock()
		err := s.casdoorAppsFor(ws).SetAppTokenLifetime(ctx, ws.CasdoorOrg, a.Name, core.ServiceAccountTokenHours)
		s.writes.Unlock()
		switch {
		case errors.Is(err, core.ErrUserNotFound):
			continue // removed meanwhile
		case err != nil:
			// The others still converge; this one is tried again.
			errs = append(errs, fmt.Errorf("set token lifetime of %s: %w", a.Name, err))
			continue
		}
		changed++
		if s.Logger != nil {
			s.Logger.InfoContext(ctx, "service account token lifetime shortened", "account", a.Name,
				"from_hours", a.TokenLifetimeHours, "to_hours", core.ServiceAccountTokenHours)
		}
	}
	return changed, errors.Join(errs...)
}

// ConvergeWorkspaceTags gives every application of ws that is shaped like
// one of its service accounts but carries no workspace's tag
// (isUntaggedAccount: made before AddUser tagged them) the workspace's
// service-account tag, writing only its tags, and returns how many it
// changed. An application carrying another workspace's tag is never
// claimed. Idempotent: a second pass changes nothing.
func (s *LakekeeperUserService) ConvergeWorkspaceTags(ctx context.Context, ws *Workspace) (int, error) {
	if err := s.checkAvailable(ws); err != nil {
		return 0, err
	}
	apps, err := s.casdoorAppsFor(ws).ListApps(ctx, ws.CasdoorOrg)
	if err != nil {
		return 0, fmt.Errorf("list casdoor apps: %w", err)
	}
	tag := serviceAccountTag(ws.Slug)
	changed := 0
	var errs []error
	for _, a := range apps {
		if !isUntaggedAccount(ws, a) {
			continue
		}
		// Under the lock of the account writes, as the lifetime converge.
		// The adapter judges the tags again on its own read just before the
		// write, so an application another workspace's process tagged since
		// the list is left to it (ErrUserNotFound), never given two tags.
		s.writes.Lock()
		wrote, err := s.casdoorAppsFor(ws).AddAppTag(ctx, ws.CasdoorOrg, a.Name, tag, serviceAccountTagPrefix)
		s.writes.Unlock()
		switch {
		case errors.Is(err, core.ErrUserNotFound):
			continue // removed, or claimed by another workspace, meanwhile
		case err != nil:
			errs = append(errs, fmt.Errorf("tag %s: %w", a.Name, err))
			continue
		case !wrote:
			continue
		}
		changed++
		if s.Logger != nil {
			s.Logger.InfoContext(ctx, "service account tagged with its workspace", "account", a.Name, "tag", tag)
		}
	}
	return changed, errors.Join(errs...)
}

// ConvergeConfinement confines every service account of ws whose client
// pair is not confined to the token endpoints (core.CasdoorApp.Confined:
// accounts made before 0.11.0 carry no "dcr" tag, so on Casdoor 4.29 their
// pair is an administrator of the workspace's organization), writing only
// its tags, and returns how many it changed. Only accounts isDataPlatformApp
// accepts, and the adapter judges the owner tag again on its own read just
// before the write. Idempotent: a second pass changes nothing.
func (s *LakekeeperUserService) ConvergeConfinement(ctx context.Context, ws *Workspace) (int, error) {
	if err := s.checkAvailable(ws); err != nil {
		return 0, err
	}
	apps, err := s.casdoorAppsFor(ws).ListApps(ctx, ws.CasdoorOrg)
	if err != nil {
		return 0, fmt.Errorf("list casdoor apps: %w", err)
	}
	changed := 0
	var errs []error
	for _, a := range apps {
		if !isDataPlatformApp(ws, a) || a.Confined {
			continue
		}
		// Under the lock of the account writes, as the other converges.
		s.writes.Lock()
		wrote, err := s.casdoorAppsFor(ws).ConfineApp(ctx, ws.CasdoorOrg, a.Name, serviceAccountTag(ws.Slug), serviceAccountTagPrefix)
		s.writes.Unlock()
		switch {
		case errors.Is(err, core.ErrUserNotFound):
			continue // removed, or no longer this workspace's, meanwhile
		case err != nil:
			errs = append(errs, fmt.Errorf("confine %s: %w", a.Name, err))
			continue
		case !wrote:
			continue
		}
		changed++
		if s.Logger != nil {
			s.Logger.InfoContext(ctx, "service account confined to the token endpoints; its client pair no longer administers the organization", "account", a.Name)
		}
	}
	return changed, errors.Join(errs...)
}

// ConvergeServiceAccounts runs the startup converges in order: the
// workspace tags first, since the other two, like every other path, see
// only tagged accounts; then the confinement and the lifetimes. All always
// run: one account a pass cannot write keeps no other account unconfined
// or its lifetime long.
func (s *LakekeeperUserService) ConvergeServiceAccounts(ctx context.Context, ws *Workspace) error {
	_, tagErr := s.ConvergeWorkspaceTags(ctx, ws)
	_, confineErr := s.ConvergeConfinement(ctx, ws)
	_, lifeErr := s.ConvergeTokenLifetimes(ctx, ws)
	return errors.Join(tagErr, confineErr, lifeErr)
}

// ConvergeServiceAccountsOnce runs ConvergeServiceAccounts until one pass
// succeeds, waiting retry after a failed one (Casdoor may start after this
// process), or until ctx ends. A workspace that manages no service accounts
// has nothing to converge.
func (s *LakekeeperUserService) ConvergeServiceAccountsOnce(ctx context.Context, ws *Workspace, retry time.Duration) {
	for {
		err := s.ConvergeServiceAccounts(ctx, ws)
		if err == nil || errors.Is(err, ErrCustomerNotProvisioned) || errors.Is(err, ErrLakekeeperUsersUnavailable) {
			return
		}
		if s.Logger != nil {
			s.Logger.WarnContext(ctx, "converge service accounts (workspace tags, confinement, token lifetimes); retrying", "error", err, "retry", retry)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(retry):
		}
	}
}

// moveRole gives the principal role on the named warehouse and takes every
// role it has on the others.
func (s *LakekeeperUserService) moveRole(ctx context.Context, ws *Workspace, lkID, role, warehouseName string) error {
	token, err := s.Tokens.GetClientToken(ctx, ws.CasdoorIssuer, ws.OIDCClientID, ws.OIDCClientSecret)
	if err != nil {
		return fmt.Errorf("get lakekeeper token: %w", err)
	}
	serviceURL := ws.LakekeeperServiceURL()
	warehouses, err := s.Lakekeeper.ListWarehouses(ctx, serviceURL, token)
	if err != nil {
		return fmt.Errorf("list warehouses: %w", err)
	}
	i := slices.IndexFunc(warehouses, func(w core.Warehouse) bool { return w.Name == warehouseName })
	if i < 0 {
		return ErrWarehouseNotFound
	}
	if err := s.Lakekeeper.AssignWarehouseRole(ctx, serviceURL, token, warehouses[i].ID, lkID, role); err != nil {
		return fmt.Errorf("assign warehouse role: %w", err)
	}
	for _, w := range warehouses {
		if w.ID == warehouses[i].ID {
			continue
		}
		if err := s.Lakekeeper.RemoveWarehouseRole(ctx, serviceURL, token, w.ID, lkID); err != nil {
			return fmt.Errorf("remove warehouse role for %s: %w", w.Name, err)
		}
	}
	return nil
}

// fillWarehouseAssignments populates roleByPrincipal and warehouseByPrincipal
// with each user's derived role and the warehouse it applies to. The customer's
// default warehouse is checked first so that, for users with a role on multiple
// warehouses, the default wins (stable with the historic single-warehouse
// behaviour). Errors are logged as warnings and the maps left as they are,
// unless strict, which returns the first.
func (s *LakekeeperUserService) fillWarehouseAssignments(ctx context.Context, ws *Workspace, roleByPrincipal, warehouseByPrincipal map[string]string, strict bool) error {
	token, err := s.Tokens.GetClientToken(ctx, ws.CasdoorIssuer, ws.OIDCClientID, ws.OIDCClientSecret)
	if err != nil {
		return s.lookupFailed(ctx, strict, "get lakekeeper token", "failed to get token for role lookup, roles will be empty", err)
	}

	serviceURL := ws.LakekeeperServiceURL()

	warehouses, err := s.Lakekeeper.ListWarehouses(ctx, serviceURL, token)
	if err != nil {
		return s.lookupFailed(ctx, strict, "list warehouses", "failed to list warehouses for role lookup, roles will be empty", err)
	}

	defaultWh := ws.LakekeeperWarehouse
	if defaultWh == "" {
		defaultWh = "default"
	}
	// Reorder so the default warehouse is inspected first.
	ordered := make([]core.Warehouse, 0, len(warehouses))
	for _, w := range warehouses {
		if w.Name == defaultWh {
			ordered = append([]core.Warehouse{w}, ordered...)
		} else {
			ordered = append(ordered, w)
		}
	}

	for _, w := range ordered {
		assignments, err := s.Lakekeeper.GetWarehouseAssignments(ctx, serviceURL, token, w.ID)
		if err != nil {
			if err := s.lookupFailed(ctx, strict, "get warehouse assignments of "+w.Name, "failed to get warehouse assignments, skipping warehouse "+w.Name, err); err != nil {
				return err
			}
			continue
		}
		applyWarehouseAssignments(w.Name, assignments, roleByPrincipal, warehouseByPrincipal)
	}
	return nil
}

// applyWarehouseAssignments records each user's derived role for one warehouse,
// keeping the first (default-first) warehouse where a user has a role.
func applyWarehouseAssignments(warehouseName string, assignments []core.WarehouseAssignment, roleByPrincipal, warehouseByPrincipal map[string]string) {
	relsByUser := make(map[string][]string)
	for _, a := range assignments {
		relsByUser[a.UserID] = append(relsByUser[a.UserID], a.Relation)
	}
	for uid, rels := range relsByUser {
		role := relationsToRole(rels)
		if role == "" {
			continue
		}
		// First warehouse (default-first) where the user has a role wins.
		if _, seen := roleByPrincipal[uid]; !seen {
			roleByPrincipal[uid] = role
			warehouseByPrincipal[uid] = warehouseName
		}
	}
}

// syncAudiences collects all service account client IDs for this customer
// and updates the Lakekeeper OIDC audience Secret + triggers a restart.
//
// VM boxes are skipped: the audience Secret lives on the box, converged by
// the box's casdoor-audience-sync CronJob from the box's own
// Casdoor — the kube.AudienceUpdater below only reaches the shared cluster.
// The box CronJob picks up a new/removed service account within one tick.
//
// A nil Audiences means this deployment has no shared-cluster Secret to
// converge (the box binary never wires one), so there is nothing to sync.
func (s *LakekeeperUserService) syncAudiences(ctx context.Context, ws *Workspace) error {
	if s.Audiences == nil || ws.OnVM {
		return nil
	}

	org := ws.CasdoorOrg

	apps, err := s.casdoorAppsFor(ws).ListApps(ctx, org)
	if err != nil {
		return fmt.Errorf("list casdoor apps: %w", err)
	}

	// Main app audience first, then all service account audiences.
	audiences := make([]string, 0, len(apps)+1)
	audiences = append(audiences, ws.OIDCClientID)
	for _, a := range apps {
		audiences = append(audiences, a.ClientID)
	}

	return s.Audiences.UpdateAudiences(ctx, ws.Namespace, audiences)
}

func validateRole(role string) error {
	switch role {
	case "reader", "writer", "admin":
		return nil
	default:
		return ErrInvalidRole
	}
}

// lookupFailed is a failed role lookup: the error when strict, else logged
// and nil.
func (s *LakekeeperUserService) lookupFailed(ctx context.Context, strict bool, what, warning string, err error) error {
	if strict {
		return fmt.Errorf("%s: %w", what, err)
	}
	s.Logger.WarnContext(ctx, warning, "error", err)
	return nil
}

// relationsToRole maps a set of Lakekeeper warehouse relations to a role name.
// This is the reverse of roleToAssignments in the lakekeeper client.
func relationsToRole(relations []string) string {
	set := make(map[string]bool, len(relations))
	for _, r := range relations {
		set[r] = true
	}

	if set["ownership"] {
		return "admin"
	}
	if set["create"] || set["modify"] {
		return "writer"
	}
	if set["describe"] || set["select"] {
		return "reader"
	}
	return ""
}
