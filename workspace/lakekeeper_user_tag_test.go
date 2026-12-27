package workspace_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// sharedCasdoor is one Casdoor organization holding the service accounts of
// two workspaces whose slugs share a prefix, acme and acme-x, as on a
// Casdoor several workspaces share: each sees the other's names in its own
// "lk-<slug>-" namespace ("lk-acme-x-bob" is in acme's).
func sharedCasdoor() []core.CasdoorApp {
	return []core.CasdoorApp{
		{Name: "lk-acme-jane", Organization: "shared", Tags: []string{"dcr", "workspace:acme"}, ClientID: "jane-client"},
		{Name: "lk-acme-x-bob", Organization: "shared", Tags: []string{"dcr", "workspace:acme-x"}, ClientID: "bob-client"},
		// Neither workspace's: no tag, another organization, two tags.
		{Name: "lk-acme-old", Organization: "shared", Tags: []string{"dcr"}, ClientID: "old-client"},
		{Name: "lk-acme-elsewhere", Organization: "other", Tags: []string{"dcr", "workspace:acme"}, ClientID: "elsewhere-client"},
		{Name: "lk-acme-both", Organization: "shared", Tags: []string{"dcr", "workspace:acme", "workspace:acme-x"}, ClientID: "both-client"},
	}
}

func sharedFixture(slug string) (*workspace.LakekeeperUserService, *mockCasdoorAppManager, *mockLakekeeperClient) {
	ws := &workspace.Workspace{
		Slug: slug, CasdoorOrg: "shared", LakekeeperURL: "https://lk.example.com",
		OIDCClientID: "cid", OIDCClientSecret: "secret", LakekeeperWarehouse: "default",
	}
	apps := &mockCasdoorAppManager{listAppsFn: func(context.Context, string) ([]core.CasdoorApp, error) {
		return sharedCasdoor(), nil
	}}
	lk := &mockLakekeeperClient{
		listWarehousesFn: func(context.Context, string, string) ([]core.Warehouse, error) {
			return []core.Warehouse{{ID: "wh-default", Name: "default"}}, nil
		},
		getWarehouseAssignmentsFn: func(context.Context, string, string, string) ([]core.WarehouseAssignment, error) {
			return []core.WarehouseAssignment{
				{UserID: "oidc~admin/lk-acme-jane", Relation: "select"},
				{UserID: "oidc~admin/lk-acme-x-bob", Relation: "select"},
			}, nil
		},
	}
	return &workspace.LakekeeperUserService{
		Workspaces:  &mockResolver{ws: ws},
		Members:     adminCaller(),
		CasdoorApps: apps,
		Tokens:      &mockTokenProvider{},
		Lakekeeper:  lk,
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, apps, lk
}

// An account is the workspace's by its tag and organization, not its name:
// acme sees and changes only jane, acme-x only bob, and neither reaches
// lk-acme-x-bob through acme's name prefix, an untagged application, one of
// another organization or one tagged for both. RemoveUser is read first
// with or without a precondition, since Casdoor deletes by name.
func TestLakekeeperUser_TagIsTheBoundary(t *testing.T) {
	ctx := context.Background()
	for slug, own := range map[string]string{"acme": "lk-acme-jane", "acme-x": "lk-acme-x-bob"} {
		t.Run(slug, func(t *testing.T) {
			svc, apps, lk := sharedFixture(slug)
			users, err := svc.ListUsers(ctx, "caller")
			if err != nil {
				t.Fatal(err)
			}
			if len(users) != 1 || users[0].ID != own {
				t.Fatalf("ListUsers = %+v, want %s alone", users, own)
			}
			for _, a := range sharedCasdoor() {
				if a.Name == own {
					continue
				}
				if _, err := svc.GetUser(ctx, "caller", a.Name, ""); !errors.Is(err, core.ErrUserNotFound) {
					t.Errorf("GetUser(%s) = %v, want ErrUserNotFound", a.Name, err)
				}
				if _, err := svc.UpdateUser(ctx, "caller", a.Name, "admin", "default", workspace.Precondition{}); !errors.Is(err, core.ErrUserNotFound) {
					t.Errorf("UpdateUser(%s) = %v, want ErrUserNotFound", a.Name, err)
				}
				if _, err := svc.RotateUserSecret(ctx, "caller", a.Name, workspace.Precondition{}); !errors.Is(err, core.ErrUserNotFound) {
					t.Errorf("RotateUserSecret(%s) = %v, want ErrUserNotFound", a.Name, err)
				}
				if err := svc.RemoveUser(ctx, "caller", a.Name, workspace.Precondition{}); !errors.Is(err, core.ErrUserNotFound) {
					t.Errorf("RemoveUser(%s) = %v, want ErrUserNotFound", a.Name, err)
				}
			}
			if len(apps.deletedApps)+len(apps.secrets) != 0 || len(lk.assigned)+len(lk.removed)+len(lk.deletedUsers) != 0 {
				t.Fatalf("a refused change touched Casdoor or Lakekeeper: deleted %v secrets %v assigned %v removed %v users %v",
					apps.deletedApps, apps.secrets, lk.assigned, lk.removed, lk.deletedUsers)
			}
			if err := svc.RemoveUser(ctx, "caller", own, workspace.Precondition{}); err != nil {
				t.Fatalf("RemoveUser(%s): %v", own, err)
			}
			if !slices.Equal(apps.deletedApps, []string{own}) {
				t.Errorf("deleted = %v, want %s", apps.deletedApps, own)
			}
		})
	}
}

// A new account carries its workspace's tag.
func TestAddUser_TagsTheApplication(t *testing.T) {
	svc, apps, _ := sharedFixture("acme-x")
	if _, err := svc.AddUser(context.Background(), "caller", "carol", "reader", "default"); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(apps.addedApps, []string{"lk-acme-x-carol"}) || !slices.Equal(apps.addedTags, []string{"workspace:acme-x"}) {
		t.Errorf("added %v with tags %v", apps.addedApps, apps.addedTags)
	}
}

// tagFixture is a Casdoor whose applications keep the tags AddAppTag adds.
func tagFixture(slug string, apps []core.CasdoorApp) (*workspace.LakekeeperUserService, *workspace.Workspace, *mockCasdoorAppManager) {
	svc, ws, m := lifetimeFixture(nil)
	ws.Slug = slug
	ws.CasdoorOrg = "shared"
	svc.Lakekeeper = &mockLakekeeperClient{listWarehousesFn: func(context.Context, string, string) ([]core.Warehouse, error) {
		return nil, nil
	}}
	var mu sync.Mutex
	m.listAppsFn = func(context.Context, string) ([]core.CasdoorApp, error) {
		mu.Lock()
		defer mu.Unlock()
		out := slices.Clone(apps)
		for i := range out {
			out[i].Tags = slices.Clone(out[i].Tags)
			out[i].Confined = slices.Contains(out[i].Tags, "dcr") // as the adapter reads it
		}
		return out, nil
	}
	m.confineFn = func(_, name, _ string) error {
		mu.Lock()
		defer mu.Unlock()
		for i := range apps {
			if apps[i].Name == name {
				apps[i].Tags = append(apps[i].Tags, "dcr")
			}
		}
		return nil
	}
	m.addTagFn = func(_, name, tag string) error {
		mu.Lock()
		defer mu.Unlock()
		for i := range apps {
			if apps[i].Name == name {
				apps[i].Tags = append(apps[i].Tags, tag)
			}
		}
		return nil
	}
	m.setLifetimeFn = func(_, name string, hours float64) error {
		mu.Lock()
		defer mu.Unlock()
		for i := range apps {
			if apps[i].Name == name {
				apps[i].TokenLifetimeHours = hours
			}
		}
		return nil
	}
	return svc, ws, m
}

// The startup converge tags the workspace's untagged accounts, those made
// before AddUser tagged them, and only those: not another workspace's
// tagged account in its namespace, not one in another organization, not the
// box's own applications. A second pass changes nothing.
func TestConvergeWorkspaceTags(t *testing.T) {
	ctx := context.Background()
	svc, ws, m := tagFixture("acme", []core.CasdoorApp{
		{Name: "lk-acme-old", Organization: "shared", Tags: []string{"dcr"}},
		{Name: "lk-acme-older", Organization: "shared"}, // no tag at all
		{Name: "lk-acme-jane", Organization: "shared", Tags: []string{"dcr", "workspace:acme"}},
		{Name: "lk-acme-x-bob", Organization: "shared", Tags: []string{"dcr", "workspace:acme-x"}},
		{Name: "lk-acme-elsewhere", Organization: "other", Tags: []string{"dcr"}},
		{Name: "lk-acme-", Organization: "shared", Tags: []string{"dcr"}},
		{Name: "dlt-worker", Organization: "shared"},
	})
	n, err := svc.ConvergeWorkspaceTags(ctx, ws)
	if err != nil || n != 2 {
		t.Fatalf("first pass = %d, %v; want 2", n, err)
	}
	if want := []string{"lk-acme-old+workspace:acme", "lk-acme-older+workspace:acme"}; !slices.Equal(m.tagged, want) {
		t.Errorf("tagged = %v, want %v", m.tagged, want)
	}
	if len(m.secrets)+len(m.lifetimes)+len(m.addedApps)+len(m.deletedApps) != 0 {
		t.Errorf("the converge changed more than the tags")
	}
	if n, err := svc.ConvergeWorkspaceTags(ctx, ws); err != nil || n != 0 {
		t.Errorf("second pass = %d, %v; want 0", n, err)
	}
	users, err := svc.ListUsers(ctx, "caller")
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, u := range users {
		ids = append(ids, u.ID)
	}
	if want := []string{"lk-acme-old", "lk-acme-older", "lk-acme-jane"}; !slices.Equal(ids, want) {
		t.Errorf("after the converge ListUsers = %v, want %v", ids, want)
	}
}

func TestConvergeWorkspaceTags_Failures(t *testing.T) {
	ctx := context.Background()
	svc, ws, m := tagFixture("acme", []core.CasdoorApp{
		{Name: "lk-acme-gone", Organization: "shared", Tags: []string{"dcr"}},
		{Name: "lk-acme-old", Organization: "shared", Tags: []string{"dcr"}},
	})
	tag := m.addTagFn
	m.addTagFn = func(org, name, t string) error {
		if name == "lk-acme-gone" {
			return core.ErrUserNotFound
		}
		return tag(org, name, t)
	}
	if n, err := svc.ConvergeWorkspaceTags(ctx, ws); err != nil || n != 1 {
		t.Errorf("with one gone = %d, %v; want 1", n, err)
	}
	m.addTagFn = func(_, name, _ string) error {
		if name == "lk-acme-gone" {
			return errors.New("casdoor refused")
		}
		return nil
	}
	if _, err := svc.ConvergeWorkspaceTags(ctx, ws); err == nil {
		t.Error("a failed tag is not reported")
	}
	if _, err := svc.ConvergeWorkspaceTags(ctx, &workspace.Workspace{Slug: "acme", LakekeeperURL: "https://lk.example.com"}); !errors.Is(err, workspace.ErrLakekeeperUsersUnavailable) {
		t.Errorf("unconfigured: err = %v", err)
	}
}

// The startup pass tags first, so an account made before both the tag and
// the short lifetime gets both in one pass.
func TestConvergeServiceAccounts_TagsBeforeLifetimes(t *testing.T) {
	svc, ws, m := tagFixture("acme", []core.CasdoorApp{
		{Name: "lk-acme-old", Organization: "shared", Tags: []string{"dcr"}, TokenLifetimeHours: 168},
	})
	if err := svc.ConvergeServiceAccounts(context.Background(), ws); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(m.tagged, []string{"lk-acme-old+workspace:acme"}) || !slices.Equal(m.lifetimes, []string{"lk-acme-old=1"}) {
		t.Errorf("tagged %v, lifetimes %v", m.tagged, m.lifetimes)
	}
}

// One account the tag pass cannot write keeps no other account's lifetime
// long: both passes run, and the error is still reported.
func TestConvergeServiceAccounts_LifetimesDespiteATagFailure(t *testing.T) {
	svc, ws, m := tagFixture("acme", []core.CasdoorApp{
		{Name: "lk-acme-stuck", Organization: "shared", Tags: []string{"dcr"}},
		{Name: "lk-acme-jane", Organization: "shared", Tags: []string{"dcr", "workspace:acme"}, TokenLifetimeHours: 168},
	})
	m.addTagFn = func(string, string, string) error { return errors.New("casdoor refused") }
	if err := svc.ConvergeServiceAccounts(context.Background(), ws); err == nil {
		t.Error("the tag failure is not reported")
	}
	if !slices.Equal(m.lifetimes, []string{"lk-acme-jane=1"}) {
		t.Errorf("lifetimes = %v, want lk-acme-jane=1", m.lifetimes)
	}
}

// Casdoor 4.29 reads "<a>-org-<b>" as application a, so no such name is
// made, and none is an account (it could not be read as itself).
func TestLakekeeperUser_SharedOrgMarkerNames(t *testing.T) {
	ctx := context.Background()
	svc, apps, _ := sharedFixture("acme")
	if _, err := svc.AddUser(ctx, "caller", "x-bob-org-z", "reader", "default"); !isInvalidName(err) {
		t.Errorf("AddUser x-bob-org-z: err = %v, want invalid name", err)
	}
	if len(apps.addedApps) != 0 {
		t.Errorf("added %v", apps.addedApps)
	}
	apps.listAppsFn = func(context.Context, string) ([]core.CasdoorApp, error) {
		return []core.CasdoorApp{{Name: "lk-acme-a-org-b", Organization: "shared", Tags: []string{"dcr", "workspace:acme"}}}, nil
	}
	if users, err := svc.ListUsers(ctx, "caller"); err != nil || len(users) != 0 {
		t.Errorf("ListUsers = %v, %v; want none", users, err)
	}
	if err := svc.RemoveUser(ctx, "caller", "lk-acme-a-org-b", workspace.Precondition{}); !errors.Is(err, core.ErrUserNotFound) || len(apps.deletedApps) != 0 {
		t.Errorf("RemoveUser: err = %v, deleted %v", err, apps.deletedApps)
	}
}

// Without an expected_version the removal's guard needs only the
// application: a role that cannot be read does not refuse it.
func TestRemoveUser_GuardReadWithoutVersionIsLenient(t *testing.T) {
	svc, apps, lk := sharedFixture("acme")
	lk.getWarehouseAssignmentsFn = func(context.Context, string, string, string) ([]core.WarehouseAssignment, error) {
		return nil, errors.New("lakekeeper: assignments unavailable")
	}
	if err := svc.RemoveUser(context.Background(), "caller", "lk-acme-jane", workspace.Precondition{}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(apps.deletedApps, []string{"lk-acme-jane"}) {
		t.Errorf("deleted = %v", apps.deletedApps)
	}
}

func isInvalidName(err error) bool {
	var e *workspace.ErrInvalidName
	return errors.As(err, &e)
}

// A slug with "org" as a word makes every name contain "-org-": refused,
// with a message about the slug rather than the name.
func TestAddUser_SlugWithOrgWord(t *testing.T) {
	for _, slug := range []string{"org", "my-org", "a-org-b"} {
		svc, apps, _ := sharedFixture(slug)
		_, err := svc.AddUser(context.Background(), "caller", "jane", "reader", "default")
		var e *workspace.ErrInvalidName
		if !errors.As(err, &e) || !strings.Contains(e.Msg, "slug") || len(apps.addedApps) != 0 {
			t.Errorf("%s: err = %v, added %v", slug, err, apps.addedApps)
		}
	}
}

// Accounts made before 0.11.0 carry no "dcr", so their client pair
// administers the organization: the converge confines the workspace's own
// accounts, and only those: not another workspace's, not one in another
// organization or tagged for two, never the box's own applications (whose
// pairs drive the admin API on purpose). A second pass changes nothing.
func TestConvergeConfinement(t *testing.T) {
	ctx := context.Background()
	svc, ws, m := tagFixture("acme", []core.CasdoorApp{
		{Name: "lk-acme-old", Organization: "shared", Tags: []string{"workspace:acme"}},
		{Name: "lk-acme-jane", Organization: "shared", Tags: []string{"dcr", "workspace:acme"}},
		{Name: "lk-acme-x-bob", Organization: "shared", Tags: []string{"workspace:acme-x"}},
		{Name: "lk-acme-elsewhere", Organization: "other", Tags: []string{"workspace:acme"}},
		{Name: "lk-acme-both", Organization: "shared", Tags: []string{"workspace:acme", "workspace:acme-x"}},
		{Name: "lk-acme-untagged", Organization: "shared"}, // the tag pass's, not this one's
		{Name: "lakekeeper", Organization: "shared"},
		{Name: "dlt-worker", Organization: "shared"},
	})
	n, err := svc.ConvergeConfinement(ctx, ws)
	if err != nil || n != 1 {
		t.Fatalf("first pass = %d, %v; want 1", n, err)
	}
	if want := []string{"lk-acme-old<workspace:acme"}; !slices.Equal(m.confined, want) {
		t.Errorf("confined = %v, want %v", m.confined, want)
	}
	if len(m.tagged)+len(m.secrets)+len(m.lifetimes)+len(m.addedApps)+len(m.deletedApps) != 0 {
		t.Errorf("the converge changed more than the confinement")
	}
	if n, err := svc.ConvergeConfinement(ctx, ws); err != nil || n != 0 {
		t.Errorf("second pass = %d, %v; want 0", n, err)
	}
	if _, err := svc.ConvergeConfinement(ctx, &workspace.Workspace{Slug: "acme", LakekeeperURL: "https://lk.example.com"}); !errors.Is(err, workspace.ErrLakekeeperUsersUnavailable) {
		t.Errorf("unconfigured: err = %v", err)
	}
}

// An account made before 0.11.0 has no tag at all and week-long tokens:
// one startup pass gives it its workspace tag, the confinement and the
// short lifetime.
func TestConvergeServiceAccounts_AccountFromBeforeDCR(t *testing.T) {
	svc, ws, m := tagFixture("acme", []core.CasdoorApp{
		{Name: "lk-acme-ancient", Organization: "shared", TokenLifetimeHours: 168},
	})
	if err := svc.ConvergeServiceAccounts(context.Background(), ws); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(m.tagged, []string{"lk-acme-ancient+workspace:acme"}) ||
		!slices.Equal(m.confined, []string{"lk-acme-ancient<workspace:acme"}) ||
		!slices.Equal(m.lifetimes, []string{"lk-acme-ancient=1"}) {
		t.Errorf("tagged %v, confined %v, lifetimes %v", m.tagged, m.confined, m.lifetimes)
	}
	if err := svc.ConvergeServiceAccounts(context.Background(), ws); err != nil || len(m.tagged)+len(m.confined)+len(m.lifetimes) != 3 {
		t.Errorf("second pass: %v, tagged %v, confined %v, lifetimes %v", err, m.tagged, m.confined, m.lifetimes)
	}
}

// One account the confinement cannot write is reported and keeps neither
// the others unconfined nor their lifetimes long; one gone (or claimed)
// meanwhile is no error.
func TestConvergeServiceAccounts_ConfinementFailures(t *testing.T) {
	svc, ws, m := tagFixture("acme", []core.CasdoorApp{
		{Name: "lk-acme-gone", Organization: "shared", Tags: []string{"workspace:acme"}, TokenLifetimeHours: 1},
		{Name: "lk-acme-stuck", Organization: "shared", Tags: []string{"workspace:acme"}, TokenLifetimeHours: 1},
		{Name: "lk-acme-old", Organization: "shared", Tags: []string{"workspace:acme"}, TokenLifetimeHours: 168},
	})
	confine := m.confineFn
	m.confineFn = func(org, name, owner string) error {
		switch name {
		case "lk-acme-gone":
			return core.ErrUserNotFound
		case "lk-acme-stuck":
			return errors.New("casdoor refused")
		}
		return confine(org, name, owner)
	}
	err := svc.ConvergeServiceAccounts(context.Background(), ws)
	if err == nil || !strings.Contains(err.Error(), "lk-acme-stuck") || strings.Contains(err.Error(), "lk-acme-gone") {
		t.Errorf("err = %v, want lk-acme-stuck's failure alone", err)
	}
	if !slices.Contains(m.confined, "lk-acme-old<workspace:acme") || !slices.Equal(m.lifetimes, []string{"lk-acme-old=1"}) {
		t.Errorf("confined %v, lifetimes %v", m.confined, m.lifetimes)
	}
}

// A name the identity provider already holds, this workspace's or
// another's, is ALREADY_EXISTS, and the error names nothing of the holder.
func TestAddUser_NameTaken(t *testing.T) {
	svc, apps, lk := sharedFixture("acme")
	apps.addErr = core.ErrUserAlreadyExists
	_, err := svc.AddUser(context.Background(), "caller", "x-bob", "reader", "default")
	if !errors.Is(err, workspace.ErrServiceAccountNameTaken) || !errors.Is(err, core.ErrUserAlreadyExists) {
		t.Fatalf("err = %v, want ErrServiceAccountNameTaken", err)
	}
	if strings.Contains(err.Error(), "acme-x") || strings.Contains(err.Error(), "shared") || strings.Contains(err.Error(), "casdoor") {
		t.Errorf("err = %q tells of the holder", err)
	}
	if len(apps.deletedApps)+len(lk.assigned)+len(lk.deletedUsers) != 0 {
		t.Errorf("a refused add touched Casdoor or Lakekeeper: deleted %v assigned %v", apps.deletedApps, lk.assigned)
	}
}

func TestSlugHoldsServiceAccounts(t *testing.T) {
	for slug, want := range map[string]bool{
		"org": false, "my-org": false, "org-x": false, "a-org-b": false,
		"acme": true, "orga": true, "my-orgs": true, "borg": true, "xorg-y": true, "or-g": true,
	} {
		if got := workspace.SlugHoldsServiceAccounts(slug); got != want {
			t.Errorf("SlugHoldsServiceAccounts(%q) = %v, want %v", slug, got, want)
		}
	}
}
