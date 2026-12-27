package casdoor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/casdoor/casdoor-go-sdk/casdoorsdk"

	"github.com/fairtier/workspace-api/core"
)

// AppManager implements core.CasdoorAppManager using the Casdoor SDK.
// It creates per-user applications for OAuth2 client_credentials authentication.
type AppManager struct {
	// Endpoint is the Casdoor base URL (e.g. "https://auth.fairtier.com").
	Endpoint string
	// ClientID is the built-in admin app client ID.
	ClientID string
	// ClientSecret is the built-in admin app client secret.
	ClientSecret string
}

// sharedOrgMarker is what Casdoor 4.29 reads an application name as
// "<application>-org-<organization>" by (util.GetSharedOrgFromApp): a get by
// a name containing it returns the application named by its first part, so
// such a name cannot be read back as itself. No name here may contain it.
const sharedOrgMarker = "-org-"

// ErrUnreadableAppName refuses an application name Casdoor would read as
// another application's (sharedOrgMarker).
var ErrUnreadableAppName = errors.New(`casdoor reads an application name containing "-org-" as another application's`)

func (m *AppManager) client(org string) *casdoorsdk.Client {
	return casdoorsdk.NewClient(m.Endpoint, m.ClientID, m.ClientSecret, "", org, "")
}

// AddApp creates a Casdoor application for the given organization, tagged
// "dcr" and tag (the workspace's service-account tag, which the workspace
// reads as the account's owner). The application is configured for
// client_credentials only (no password grant). Casdoor auto-generates
// ClientId and ClientSecret.
//
// The "dcr" tag is load-bearing, not cosmetic. Casdoor accepts an
// application's clientId/clientSecret as API authentication on any /api/*
// path, and an untagged application's subject ("app/<name>") acts as an
// administrator: on Casdoor 4.29 of the application's organization (of
// every organization when the application is in "built-in"), on 3.x of the
// whole Casdoor — so the pair handed to a service-account holder would carry
// management authority (checked against 4.29.0: an untagged pair lists and
// adds the organization's users, the same pair tagged "dcr" is refused both
// and still gets its token). The tag moves the subject
// to "app-dcr", whose policy covers only /api/login/oauth/*,
// /api/get-oauth-token, /api/userinfo and /api/get-application: everything a
// client-credentials service account needs to obtain and spend a token, and
// nothing that administers anything. Casdoor 4.29 also reads an
// application's other tags as a sign-in allowlist for people; a
// client-credentials application signs nobody in, so tag limits nothing.
//
// The read-back that collects the generated client must show the
// application just made (its name, organization and tag): anything else is
// an error, never another application's client pair.
func (m *AppManager) AddApp(_ context.Context, org, name, tag string) (*core.CasdoorApp, error) {
	if strings.Contains(name, sharedOrgMarker) {
		return nil, ErrUnreadableAppName
	}
	app := &casdoorsdk.Application{
		Owner:                "admin",
		Name:                 name,
		Organization:         org,
		DisplayName:          name,
		Tags:                 []string{dcrTag, tag},
		GrantTypes:           []string{"client_credentials"},
		TokenFormat:          "JWT",
		ExpireInHours:        core.ServiceAccountTokenHours,
		RefreshExpireInHours: 336,
	}

	if ok, err := m.client(org).AddApplication(app); err != nil || !ok {
		return nil, m.addFailed(org, name, err)
	}

	// Casdoor generates ClientId and ClientSecret on creation. Fetch to get them.
	created, err := m.client(org).GetApplication(name)
	if err != nil {
		return nil, fmt.Errorf("casdoor get application after creation: %w", err)
	}
	if created == nil {
		return nil, fmt.Errorf("casdoor application %q not found after creation", name)
	}
	if created.Name != name || created.Organization != org || !slices.Contains(created.Tags, tag) {
		// Not deleted: what answers under the name is not what was just
		// made (another writer replaced it), so it may be anyone's.
		return nil, fmt.Errorf("casdoor application %q read back as another application after creation", name)
	}

	return &core.CasdoorApp{
		Name:         created.Name,
		ClientID:     created.ClientId,
		ClientSecret: created.ClientSecret,
		Organization: created.Organization,
		Tags:         created.Tags,
	}, nil
}

// addFailed is the error of an add Casdoor refused (err, or nil for one it
// answered unaffected). Names are global (owner "admin"), and Casdoor 4.29
// refuses a taken one only by its database's unique key, an error whose
// text is the database's: a name that reads back is core.ErrUserAlreadyExists,
// whoever holds it, here or in another organization, and names nobody. An add
// Casdoor stored but whose answer was lost reads back too and is reported as
// taken: the application is left (it may be anyone's by the time of the read).
func (m *AppManager) addFailed(org, name string, err error) error {
	if taken, _ := m.client(org).GetApplication(name); taken != nil || err == nil {
		return core.ErrUserAlreadyExists
	}
	return fmt.Errorf("casdoor add application: %w", err)
}

// DeleteApp deletes a Casdoor application by name within the given
// organization. Casdoor 4.29 matches the owner, the name and the
// organization the body names, and nothing else (no tag): the caller decides
// whose application it is before it calls this.
func (m *AppManager) DeleteApp(_ context.Context, org, name string) error {
	ok, err := m.client(org).DeleteApplication(&casdoorsdk.Application{
		Owner:        "admin",
		Name:         name,
		Organization: org,
	})
	if err != nil {
		return fmt.Errorf("casdoor delete application: %w", err)
	}
	if !ok {
		return core.ErrUserNotFound
	}
	return nil
}

// SetAppSecret replaces an application's client secret, keeping the rest of
// it (updateColumn). Casdoor's "Affected" is the answer: the old secret is
// gone then, so a read-back that fails must not lose the new one; only a
// read-back that shows another secret is an error.
func (m *AppManager) SetAppSecret(_ context.Context, org, name, secret string) error {
	return m.updateColumn(org, name, "clientSecret",
		func(*casdoorsdk.Application) (any, bool) { return secret, true },
		func(a *casdoorsdk.Application) bool { return a.ClientSecret == secret })
}

// SetAppTokenLifetime sets how long the access tokens an application issues
// live (Casdoor's expireInHours), keeping the rest of it. Tokens already
// issued keep the lifetime they were issued with (updateColumn).
func (m *AppManager) SetAppTokenLifetime(_ context.Context, org, name string, hours float64) error {
	return m.updateColumn(org, name, "expireInHours",
		func(*casdoorsdk.Application) (any, bool) { return hours, true },
		func(a *casdoorsdk.Application) bool { return a.ExpireInHours == hours })
}

// AddAppTag adds tag to an application's tags, keeping its other tags ("dcr"
// above all, which confines what its client pair may call) and the rest of
// it (updateColumn), and reports whether it wrote. The tags are judged on
// the application as read just before the write: one that already carries
// any tag starting with exclusive (tag itself or another owner's) is not
// written, and one carrying another such tag is core.ErrUserNotFound (not
// the caller's).
func (m *AppManager) AddAppTag(_ context.Context, org, name, tag, exclusive string) (bool, error) {
	return m.addTag(org, name, func(tags []string) (string, bool) {
		for _, t := range tags {
			if strings.HasPrefix(t, exclusive) {
				return "", t != tag
			}
		}
		return tag, false
	})
}

// dcrTag confines an application's client pair to the token endpoints
// (AddApp says why); ConfineApp adds it to an application made without it.
const dcrTag = "dcr"

// cimdTag confines a pair as "dcr" does (Casdoor's IsDynamicClient); no
// application here is made with it.
const cimdTag = "cimd"

// ConfineApp adds "dcr" to an application's tags, keeping the others and
// the rest of it (updateColumn), and reports whether it wrote: workspace-api
// before 0.11.0 made service accounts without it, so their client pair is
// an administrator of the organization on Casdoor 4.29 (AddApp). Judged on
// the application as read just before the write: unless its only tag
// starting with ownerPrefix is owner (still the caller's account), it is
// core.ErrUserNotFound and not written; one already carrying "dcr" is not
// written.
func (m *AppManager) ConfineApp(_ context.Context, org, name, owner, ownerPrefix string) (bool, error) {
	return m.addTag(org, name, func(tags []string) (string, bool) {
		var owners []string
		for _, t := range tags {
			if strings.HasPrefix(t, ownerPrefix) {
				owners = append(owners, t)
			}
		}
		if len(owners) != 1 || owners[0] != owner {
			return "", true
		}
		if slices.Contains(tags, dcrTag) || slices.Contains(tags, cimdTag) {
			return "", false
		}
		return dcrTag, false
	})
}

// addTag adds the tag judge names for the application's tags as read just
// before the write (updateColumn), and reports whether it wrote. judge
// answers "" to write nothing, and notOurs for an application that is not
// the caller's (core.ErrUserNotFound, nothing written).
func (m *AppManager) addTag(org, name string, judge func(tags []string) (add string, notOurs bool)) (bool, error) {
	var want []string
	var notOurs bool
	err := m.updateColumn(org, name, "tags",
		func(a *casdoorsdk.Application) (any, bool) {
			var add string
			if add, notOurs = judge(a.Tags); add == "" || notOurs {
				return nil, false
			}
			want = append(slices.Clone(a.Tags), add)
			return want, true
		},
		func(a *casdoorsdk.Application) bool { return slices.Equal(a.Tags, want) })
	switch {
	case err != nil:
		return false, err
	case notOurs:
		return false, core.ErrUserNotFound
	}
	return want != nil, nil
}

// updateColumn sets one column of an application of org to the value value
// gives for the application as read (none when it answers false: nothing is
// written): it is read to check it is org's, and the update names only that column and posts the
// application's key (owner, name, organization) and the column, nothing
// else. Casdoor 4.29's update writes the column named and every other
// non-empty field of the body, so the application as read would write back
// fields another writer changed meanwhile (another replica's rotation or
// lifetime converge, an edit in the Casdoor UI) and undo it, such as
// restoring a secret a rotation had just replaced; a field the body leaves
// out is left alone (checked against Casdoor 4.29.0; the SDK's own
// UpdateApplication writes all columns, zeroing those it does not know). An
// application of another organization is core.ErrUserNotFound, never
// written, and so is one that reads back under another name (sharedOrgMarker).
// Once Casdoor answers "Affected" the change is made; a read-back
// that fails is not an error, one that shows another value (held reports
// whether it shows the new one) is.
func (m *AppManager) updateColumn(org, name, column string, value func(*casdoorsdk.Application) (any, bool), held func(*casdoorsdk.Application) bool) error {
	c := m.client(org)
	app, err := readOwn(c, org, name)
	if err != nil {
		return err
	}
	v, write := value(app)
	if !write {
		return nil
	}
	if err := postColumn(c, app, column, v); err != nil {
		return err
	}
	if got, err := c.GetApplication(name); err == nil && got != nil && !held(got) {
		return fmt.Errorf("casdoor application %q does not hold the new %s after update", name, column)
	}
	return nil
}

// readOwn is org's application name, read as itself: core.ErrUserNotFound
// when there is none, it is another organization's, or the name is one
// Casdoor reads as another application's (sharedOrgMarker).
func readOwn(c *casdoorsdk.Client, org, name string) (*casdoorsdk.Application, error) {
	if strings.Contains(name, sharedOrgMarker) {
		return nil, core.ErrUserNotFound
	}
	app, err := c.GetApplication(name)
	if err != nil {
		return nil, fmt.Errorf("casdoor get application: %w", err)
	}
	if app == nil || app.Name != name || app.Organization != org {
		return nil, core.ErrUserNotFound
	}
	return app, nil
}

// postColumn is updateColumn's write: the update naming column, with a body
// of app's key and the value, answered "Affected".
func postColumn(c *casdoorsdk.Client, app *casdoorsdk.Application, column string, value any) error {
	body, err := json.Marshal(map[string]any{"owner": app.Owner, "name": app.Name, "organization": app.Organization, column: value})
	if err != nil {
		return fmt.Errorf("encode application: %w", err)
	}
	resp, err := c.DoPost("update-application", map[string]string{
		"id":      "admin/" + app.Name,
		"columns": column,
	}, body, false, false)
	if err != nil {
		return fmt.Errorf("casdoor update application: %w", err)
	}
	if resp.Data != "Affected" {
		return fmt.Errorf("casdoor update application %q: not updated", app.Name)
	}
	return nil
}

// ListApps returns all Casdoor applications for the given organization,
// excluding the management application (lakekeeper-*).
func (m *AppManager) ListApps(_ context.Context, org string) ([]core.CasdoorApp, error) {
	apps, err := m.client(org).GetOrganizationApplications()
	if err != nil {
		return nil, fmt.Errorf("casdoor list applications: %w", err)
	}

	result := make([]core.CasdoorApp, 0, len(apps))
	for _, a := range apps {
		// Skip the management application (created by Terraform).
		if len(a.GrantTypes) != 1 || a.GrantTypes[0] != "client_credentials" {
			continue
		}
		result = append(result, core.CasdoorApp{
			Name:               a.Name,
			ClientID:           a.ClientId,
			ClientSecret:       a.ClientSecret,
			Organization:       a.Organization,
			Tags:               a.Tags,
			Confined:           slices.Contains(a.Tags, dcrTag) || slices.Contains(a.Tags, cimdTag),
			TokenLifetimeHours: a.ExpireInHours,
		})
	}
	return result, nil
}
