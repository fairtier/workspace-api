package casdoor

import (
	"context"
	"encoding/json"
	"fmt"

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

func (m *AppManager) client(org string) *casdoorsdk.Client {
	return casdoorsdk.NewClient(m.Endpoint, m.ClientID, m.ClientSecret, "", org, "")
}

// AddApp creates a Casdoor application for the given organization.
// The application is configured for client_credentials only (no password grant).
// Casdoor auto-generates ClientId and ClientSecret.
//
// The "dcr" tag is load-bearing, not cosmetic. Casdoor accepts an
// application's clientId/clientSecret as API authentication on any /api/*
// path, and an untagged application's subject ("app") is allowed everything by
// the built-in policy — so the pair handed to a service-account holder would
// carry management authority over the whole Casdoor. The tag moves the subject
// to "app-dcr", whose policy covers only /api/login/oauth/*,
// /api/get-oauth-token, /api/userinfo and /api/get-application: everything a
// client-credentials service account needs to obtain and spend a token, and
// nothing that administers anything.
func (m *AppManager) AddApp(_ context.Context, org, name string) (*core.CasdoorApp, error) {
	app := &casdoorsdk.Application{
		Owner:                "admin",
		Name:                 name,
		Organization:         org,
		DisplayName:          name,
		Tags:                 []string{"dcr"},
		GrantTypes:           []string{"client_credentials"},
		TokenFormat:          "JWT",
		ExpireInHours:        core.ServiceAccountTokenHours,
		RefreshExpireInHours: 336,
	}

	ok, err := m.client(org).AddApplication(app)
	if err != nil {
		return nil, fmt.Errorf("casdoor add application: %w", err)
	}
	if !ok {
		return nil, core.ErrUserAlreadyExists
	}

	// Casdoor generates ClientId and ClientSecret on creation. Fetch to get them.
	created, err := m.client(org).GetApplication(name)
	if err != nil {
		return nil, fmt.Errorf("casdoor get application after creation: %w", err)
	}
	if created == nil {
		return nil, fmt.Errorf("casdoor application %q not found after creation", name)
	}

	return &core.CasdoorApp{
		Name:         created.Name,
		ClientID:     created.ClientId,
		ClientSecret: created.ClientSecret,
	}, nil
}

// DeleteApp deletes a Casdoor application by name within the given organization.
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
		func(a *casdoorsdk.Application) any { a.ClientSecret = secret; return a },
		func(a *casdoorsdk.Application) bool { return a.ClientSecret == secret })
}

// SetAppTokenLifetime sets how long the access tokens an application issues
// live (Casdoor's expireInHours), keeping the rest of it. Tokens already
// issued keep the lifetime they were issued with.
//
// The body carries the application's key and the lifetime alone, never the
// application as read: Casdoor 4.29 stores every non-empty field it is sent
// besides the columns named, so a whole body would write back a client
// secret read before a rotation that landed meanwhile, and restore the old
// secret. With columns=expireInHours a key-only body changes that column and
// nothing else (checked against Casdoor 4.29.0).
func (m *AppManager) SetAppTokenLifetime(_ context.Context, org, name string, hours float64) error {
	return m.updateColumn(org, name, "expireInHours",
		func(a *casdoorsdk.Application) any {
			return map[string]any{"owner": a.Owner, "name": a.Name, "organization": a.Organization, "expireInHours": hours}
		},
		func(a *casdoorsdk.Application) bool { return a.ExpireInHours == hours })
}

// updateColumn changes one column of an application of org: it is read,
// body builds what is posted from it, and the update names only that
// column. Casdoor's update then writes the column named and every other
// field the body sets; a field the body leaves out is left alone (the SDK's
// own UpdateApplication writes all columns, zeroing those it does not
// know). An application of another organization is core.ErrUserNotFound,
// never written. Once Casdoor answers "Affected" the change is made; a
// read-back that fails is not an error, one that shows another value (held
// reports whether it shows the new one) is.
func (m *AppManager) updateColumn(org, name, column string, build func(*casdoorsdk.Application) any, held func(*casdoorsdk.Application) bool) error {
	c := m.client(org)
	app, err := c.GetApplication(name)
	if err != nil {
		return fmt.Errorf("casdoor get application: %w", err)
	}
	if app == nil || app.Organization != org {
		return core.ErrUserNotFound
	}
	body, err := json.Marshal(build(app))
	if err != nil {
		return fmt.Errorf("encode application: %w", err)
	}
	resp, err := c.DoPost("update-application", map[string]string{
		"id":      "admin/" + name,
		"columns": column,
	}, body, false, false)
	if err != nil {
		return fmt.Errorf("casdoor update application: %w", err)
	}
	if resp.Data != "Affected" {
		return fmt.Errorf("casdoor update application %q: not updated", name)
	}
	if got, err := c.GetApplication(name); err == nil && got != nil && !held(got) {
		return fmt.Errorf("casdoor application %q does not hold the new %s after update", name, column)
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
			TokenLifetimeHours: a.ExpireInHours,
		})
	}
	return result, nil
}
