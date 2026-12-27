package workspace_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// Every change to a service account hands its credentials (or its grant) to
// whoever makes it, so only an administrator may: a member, a non-member
// and a caller the directory cannot place are all refused before Casdoor or
// Lakekeeper is touched. Reads stay open to every member and carry no
// secret.
func TestLakekeeperUser_WritesAreAdministratorOnly(t *testing.T) {
	ctx := context.Background()
	directories := map[string]struct {
		dir  workspace.MemberDirectory
		want error
	}{
		"member": {&workspace.StaticMemberDirectory{Members: []workspace.Member{{Subject: "caller"}}}, workspace.ErrServiceAccountNotAdmin},
		"not a member": {
			&workspace.StaticMemberDirectory{Members: []workspace.Member{{Subject: "someone-else", Admin: true}}},
			workspace.ErrServiceAccountNotAdmin,
		},
		"directory down": {&workspace.StaticMemberDirectory{Err: errors.New("casdoor: connection refused")}, workspace.ErrMembersUnavailable},
		"no directory":   {nil, workspace.ErrMembersUnavailable},
	}
	for name, tc := range directories {
		t.Run(name, func(t *testing.T) {
			svc, lk, _ := usersFixture()
			apps := svc.CasdoorApps.(*mockCasdoorAppManager)
			svc.Members = tc.dir
			cur, err := svc.GetUser(ctx, "caller", "lk-acme-jane", "")
			if err != nil {
				t.Fatalf("a read needs no role: %v", err)
			}
			pre := workspace.IfVersion(cur.Version)
			if _, err := svc.AddUser(ctx, "caller", "eve", "admin", "default"); !errors.Is(err, tc.want) {
				t.Errorf("AddUser: err = %v, want %v", err, tc.want)
			}
			// Invalid input is refused as not allowed too: the administrator check
			// comes first, so a member learns nothing from the answer.
			if _, err := svc.AddUser(ctx, "caller", "Not A Label", "owner", "default"); !errors.Is(err, tc.want) {
				t.Errorf("AddUser with bad input: err = %v, want %v", err, tc.want)
			}
			if _, err := svc.UpdateUser(ctx, "caller", "lk-acme-jane", "admin", "", pre); !errors.Is(err, tc.want) {
				t.Errorf("UpdateUser: err = %v, want %v", err, tc.want)
			}
			if _, err := svc.RotateUserSecret(ctx, "caller", "lk-acme-jane", pre); !errors.Is(err, tc.want) {
				t.Errorf("RotateUserSecret: err = %v, want %v", err, tc.want)
			}
			if err := svc.RemoveUser(ctx, "caller", "lk-acme-jane", pre); !errors.Is(err, tc.want) {
				t.Errorf("RemoveUser: err = %v, want %v", err, tc.want)
			}
			// Not an account of this workspace: still refused as not allowed,
			// not as not found.
			if err := svc.RemoveUser(ctx, "caller", "acme-console", pre); !errors.Is(err, tc.want) {
				t.Errorf("RemoveUser of a foreign app: err = %v, want %v", err, tc.want)
			}
			if len(apps.addedApps)+len(apps.deletedApps)+len(apps.secrets) != 0 || len(lk.assigned)+len(lk.removed)+len(lk.deletedUsers) != 0 {
				t.Errorf("a refused change touched Casdoor or Lakekeeper: added %v deleted %v secrets %v assigned %v removed %v users %v",
					apps.addedApps, apps.deletedApps, apps.secrets, lk.assigned, lk.removed, lk.deletedUsers)
			}
			list, err := svc.ListUsers(ctx, "caller")
			if err != nil || len(list) == 0 {
				t.Fatalf("ListUsers = %v, %v", list, err)
			}
			for _, u := range list {
				if u.ClientSecret != "" {
					t.Errorf("ListUsers shows the secret of %s", u.ID)
				}
			}
		})
	}
}

// The administrator's changes go through.
func TestLakekeeperUser_AdministratorWrites(t *testing.T) {
	ctx := context.Background()
	svc, _, _ := usersFixture()
	apps := svc.CasdoorApps.(*mockCasdoorAppManager)
	cur, err := svc.GetUser(ctx, "caller", "lk-acme-jane", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.RotateUserSecret(ctx, "caller", "lk-acme-jane", workspace.IfVersion(cur.Version)); err != nil {
		t.Errorf("RotateUserSecret: %v", err)
	}
	if _, err := svc.AddUser(ctx, "caller", "bob", "reader", "default"); err != nil {
		t.Errorf("AddUser: %v", err)
	}
	if len(apps.secrets) != 1 || len(apps.addedApps) != 1 {
		t.Errorf("secrets %v added %v", apps.secrets, apps.addedApps)
	}
}

func lifetimeFixture(apps []core.CasdoorApp) (*workspace.LakekeeperUserService, *workspace.Workspace, *mockCasdoorAppManager) {
	ws := &workspace.Workspace{
		Slug: "acme", CasdoorOrg: "customer-acme", LakekeeperURL: "https://lk.example.com",
		OIDCClientID: "cid", OIDCClientSecret: "secret",
	}
	var mu sync.Mutex
	m := &mockCasdoorAppManager{}
	m.listAppsFn = func(context.Context, string) ([]core.CasdoorApp, error) {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(apps), nil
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
	svc := &workspace.LakekeeperUserService{
		Workspaces:  &mockResolver{ws: ws},
		CasdoorApps: m,
		Tokens:      &mockTokenProvider{},
		Lakekeeper:  &mockLakekeeperClient{},
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	return svc, ws, m
}

// Accounts made with week-long tokens get the short lifetime; nothing else
// is written, no other application is, and a second pass changes nothing.
func TestConvergeTokenLifetimes(t *testing.T) {
	ctx := context.Background()
	svc, ws, m := lifetimeFixture([]core.CasdoorApp{
		{Organization: "customer-acme", Tags: acmeTags, Name: "lk-acme-jane", TokenLifetimeHours: 168},
		{Organization: "customer-acme", Tags: acmeTags, Name: "lk-acme-bob", TokenLifetimeHours: core.ServiceAccountTokenHours},
		{Organization: "customer-acme", Tags: acmeTags, Name: "lk-acme-zero", TokenLifetimeHours: 0},
		{Name: "acme-console", TokenLifetimeHours: 168}, // the workspace's own app
		{Name: "lk-other-x", TokenLifetimeHours: 168},   // another workspace's namespace
	})
	n, err := svc.ConvergeTokenLifetimes(ctx, ws)
	if err != nil || n != 2 {
		t.Fatalf("first pass = %d, %v; want 2", n, err)
	}
	if want := []string{"lk-acme-jane=1", "lk-acme-zero=1"}; !slices.Equal(m.lifetimes, want) {
		t.Errorf("set = %v, want %v", m.lifetimes, want)
	}
	if len(m.secrets)+len(m.addedApps)+len(m.deletedApps) != 0 {
		t.Errorf("the converge changed more than the lifetime")
	}
	if n, err := svc.ConvergeTokenLifetimes(ctx, ws); err != nil || n != 0 {
		t.Errorf("second pass = %d, %v; want 0", n, err)
	}
}

func TestConvergeTokenLifetimes_Failures(t *testing.T) {
	ctx := context.Background()
	svc, ws, m := lifetimeFixture([]core.CasdoorApp{
		{Organization: "customer-acme", Tags: acmeTags, Name: "lk-acme-gone", TokenLifetimeHours: 168},
		{Organization: "customer-acme", Tags: acmeTags, Name: "lk-acme-jane", TokenLifetimeHours: 168},
	})
	// One removed meanwhile is skipped; the rest still converge.
	m.setLifetimeFn = func(_, name string, _ float64) error {
		if name == "lk-acme-gone" {
			return core.ErrUserNotFound
		}
		return nil
	}
	if n, err := svc.ConvergeTokenLifetimes(ctx, ws); err != nil || n != 1 {
		t.Errorf("with one gone = %d, %v; want 1", n, err)
	}
	// One that fails is reported, and does not keep the others back.
	m.setLifetimeFn = func(_, name string, _ float64) error {
		if name == "lk-acme-gone" {
			return errors.New("casdoor refused")
		}
		return nil
	}
	if n, err := svc.ConvergeTokenLifetimes(ctx, ws); err == nil || n != 1 {
		t.Errorf("with one failing = %d, %v; want 1 and an error", n, err)
	}
	// A workspace that manages no service accounts has nothing to do.
	if _, err := svc.ConvergeTokenLifetimes(ctx, &workspace.Workspace{Slug: "acme", LakekeeperURL: "https://lk.example.com"}); !errors.Is(err, workspace.ErrLakekeeperUsersUnavailable) {
		t.Errorf("unconfigured: err = %v", err)
	}
}

// The startup pass retries until Casdoor answers, then stops.
func TestConvergeServiceAccountsOnce_RetriesUntilDone(t *testing.T) {
	svc, ws, m := lifetimeFixture([]core.CasdoorApp{{Organization: "customer-acme", Tags: acmeTags, Name: "lk-acme-jane", TokenLifetimeHours: 168}})
	list := m.listAppsFn
	calls := 0
	m.listAppsFn = func(ctx context.Context, org string) ([]core.CasdoorApp, error) {
		calls++
		if calls <= 6 { // two whole passes, three lists each
			return nil, errors.New("casdoor not up yet")
		}
		return list(ctx, org)
	}
	done := make(chan struct{})
	go func() {
		svc.ConvergeServiceAccountsOnce(t.Context(), ws, time.Millisecond)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("did not finish")
	}
	// Two failed passes, then one that lists for the tags, the
	// confinement and the lifetimes.
	if calls != 9 || !slices.Equal(m.lifetimes, []string{"lk-acme-jane=1"}) {
		t.Errorf("calls = %d, set = %v", calls, m.lifetimes)
	}
	// Unconfigured: returns at once.
	svc.ConvergeServiceAccountsOnce(t.Context(), &workspace.Workspace{Slug: "acme"}, time.Hour)
}
