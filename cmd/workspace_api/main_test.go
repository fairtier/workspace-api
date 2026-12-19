package main

import (
	"log/slog"
	"slices"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

func TestLoadStaticWorkspaceValidation(t *testing.T) {
	const (
		validOrg    = "customer-acme"
		validIssuer = "https://auth.customer-acme.example.com"
	)
	tests := []struct {
		name    string
		slug    string
		domain  string
		org     string
		issuer  string
		wantErr bool
	}{
		{name: "valid", slug: "acme", domain: "customer-acme.example.com", org: validOrg, issuer: validIssuer},
		{name: "wildcard domain accepted after strip", slug: "acme", domain: "*.customer-acme.example.com", org: validOrg, issuer: validIssuer},
		{name: "missing slug", slug: "", domain: "customer-acme.example.com", org: validOrg, issuer: validIssuer, wantErr: true},
		{name: "uppercase slug", slug: "Acme", domain: "customer-acme.example.com", org: validOrg, issuer: validIssuer, wantErr: true},
		{name: "underscore slug", slug: "ac_me", domain: "customer-acme.example.com", org: validOrg, issuer: validIssuer, wantErr: true},
		{name: "missing domain", slug: "acme", domain: "", org: validOrg, issuer: validIssuer, wantErr: true},
		{name: "domain with scheme", slug: "acme", domain: "https://customer-acme.example.com", org: validOrg, issuer: validIssuer, wantErr: true},
		{name: "domain with path", slug: "acme", domain: "customer-acme.example.com/api", org: validOrg, issuer: validIssuer, wantErr: true},
		{name: "single-label domain", slug: "acme", domain: "localhost", org: validOrg, issuer: validIssuer, wantErr: true},
		{name: "uppercase domain", slug: "acme", domain: "customer-ACME.example.com", org: validOrg, issuer: validIssuer, wantErr: true},
		{name: "missing casdoor org", slug: "acme", domain: "customer-acme.example.com", org: "", issuer: validIssuer, wantErr: true},
		{name: "missing casdoor issuer", slug: "acme", domain: "customer-acme.example.com", org: validOrg, issuer: "", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("WORKSPACE_SLUG", tt.slug)
			t.Setenv("WORKSPACE_CUSTOMER_DOMAIN", tt.domain)
			t.Setenv("WORKSPACE_CASDOOR_ORG", tt.org)
			t.Setenv("WORKSPACE_CASDOOR_ISSUER", tt.issuer)

			ws, err := loadStaticWorkspace()
			if (err != nil) != tt.wantErr {
				t.Fatalf("loadStaticWorkspace() error = %v, wantErr %v", err, tt.wantErr)
			}
			if err != nil {
				return
			}
			// The wildcard prefix must be gone from every derived endpoint.
			if ws.CustomerDomain != "customer-acme.example.com" {
				t.Errorf("CustomerDomain = %q, want customer-acme.example.com", ws.CustomerDomain)
			}
			// Casdoor org and issuer are taken verbatim from env, never derived.
			if ws.CasdoorOrg != validOrg {
				t.Errorf("CasdoorOrg = %q, want %q", ws.CasdoorOrg, validOrg)
			}
			if ws.CasdoorIssuer != validIssuer {
				t.Errorf("CasdoorIssuer = %q, want %q", ws.CasdoorIssuer, validIssuer)
			}
		})
	}
}

func TestCORSAllowedOrigins(t *testing.T) {
	tests := []struct {
		name  string
		env   string
		want  []string
		first string
	}{
		{name: "unset", env: "", want: nil, first: ""},
		{name: "single", env: "https://console.example.com", want: []string{"https://console.example.com"}, first: "https://console.example.com"},
		{
			name:  "spaces and empties trimmed",
			env:   " https://a.example.com , https://b.example.com ,,",
			want:  []string{"https://a.example.com", "https://b.example.com"},
			first: "https://a.example.com",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("CORS_ALLOWED_ORIGINS", tt.env)
			if got := corsAllowedOrigins(); !slices.Equal(got, tt.want) {
				t.Errorf("corsAllowedOrigins() = %q, want %q", got, tt.want)
			}
			if got := firstCORSOrigin(); got != tt.first {
				t.Errorf("firstCORSOrigin() = %q, want %q", got, tt.first)
			}
		})
	}
}

func TestLoadFileDropMaxBytes(t *testing.T) {
	tests := []struct {
		name string
		env  string
		want int64
	}{
		{name: "unset uses default", env: "", want: workspace.DefaultUploadMaxBytes},
		{name: "valid override", env: "1048576", want: 1048576},
		{name: "non-numeric falls back", env: "lots", want: workspace.DefaultUploadMaxBytes},
		{name: "negative falls back", env: "-1", want: workspace.DefaultUploadMaxBytes},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("FILEDROP_MAX_BYTES", tt.env)
			if got := loadFileDropMaxBytes(); got != tt.want {
				t.Errorf("loadFileDropMaxBytes() = %d, want %d", got, tt.want)
			}
		})
	}
}

// The Console's own app is always an accepted audience — the token the
// Console holds is the one it sends — and AUTH_EXPECTED_AUDIENCES only adds
// to it. Nothing configured yields nothing, which UserAuth refuses.
func TestUserAudiences(t *testing.T) {
	tests := []struct {
		name, console, extra string
		want                 []string
	}{
		{name: "console only", console: "console-id", want: []string{"console-id"}},
		{name: "console listed again", console: "console-id", extra: "console-id", want: []string{"console-id"}},
		{name: "console plus extra", console: "console-id", extra: " other-id ,", want: []string{"console-id", "other-id"}},
		{name: "extra only", extra: "other-id", want: []string{"other-id"}},
		{name: "nothing"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := userAudiences(tt.console, tt.extra); !slices.Equal(got, tt.want) {
				t.Errorf("userAudiences(%q, %q) = %q, want %q", tt.console, tt.extra, got, tt.want)
			}
		})
	}
}

// consoleUserAuth is the box's whole Console token policy; a dropped field
// here (the organization above all) would pass every core test, so pin it.
func TestConsoleUserAuth(t *testing.T) {
	t.Setenv("AUTH_EXPECTED_AUDIENCES", "extra-id")
	ws := &workspace.Workspace{CasdoorIssuer: "https://auth.customer-acme.example.com", CasdoorOrg: "acme"}
	got := consoleUserAuth(slog.New(slog.DiscardHandler), nil, ws, "console-id")
	if got.Issuer != ws.CasdoorIssuer || got.Organization != ws.CasdoorOrg ||
		!slices.Equal(got.Audiences, []string{"console-id", "extra-id"}) {
		t.Errorf("consoleUserAuth() = issuer %q, organization %q, audiences %q", got.Issuer, got.Organization, got.Audiences)
	}
}

func TestInternalWorkerApp(t *testing.T) {
	get := func(v string) func(string) string {
		return func(k string) string {
			if k == "INTERNAL_WORKER_APP" {
				return v
			}
			return ""
		}
	}
	// The default is the application the workspace GitOps tree creates for
	// the dlt-worker, so a box that sets nothing keeps its worker.
	if got := internalWorkerApp(get("")); got != "dlt-worker" {
		t.Errorf("default = %q, want dlt-worker", got)
	}
	if got := internalWorkerApp(get(" my-worker ")); got != "my-worker" {
		t.Errorf("override = %q, want my-worker", got)
	}
}
