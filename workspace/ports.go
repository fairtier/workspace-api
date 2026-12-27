package workspace

import (
	"context"

	"github.com/fairtier/workspace-api/core"
)

// The interfaces here are the workspace plane's consumer-defined view of
// shared clients (Lakekeeper, Casdoor). The control plane declares its own
// (wider) interfaces over the same concrete clients; both are satisfied
// structurally, so neither plane imports the other.

// LakekeeperClient is the warehouse/user-management surface of the
// Lakekeeper REST API the workspace plane drives. Provisioning-only
// operations (Bootstrap, storage migration) belong to the control plane.
type LakekeeperClient interface {
	CreateWarehouse(ctx context.Context, lakekeeperURL string, token string, name string, s3 core.S3Config) (warehouseName string, err error)
	ListWarehouses(ctx context.Context, lakekeeperURL string, token string) ([]core.Warehouse, error)
	GetWarehouseID(ctx context.Context, lakekeeperURL, token, warehouseName string) (warehouseID string, err error)
	CreateUser(ctx context.Context, lakekeeperURL, token, userID, name string) error
	DeleteUser(ctx context.Context, lakekeeperURL, token, userID string) error
	AssignWarehouseRole(ctx context.Context, lakekeeperURL, token, warehouseID, userID, role string) error
	RemoveWarehouseRole(ctx context.Context, lakekeeperURL, token, warehouseID, userID string) error
	// GetWarehouseAssignments returns all user-to-relation assignments for a
	// warehouse. Used to resolve which role each user has.
	GetWarehouseAssignments(ctx context.Context, lakekeeperURL, token, warehouseID string) ([]core.WarehouseAssignment, error)
	// UpdateWarehouseCredential replaces only the warehouse's storage
	// credential (the credential fields of s3, by its delegation mode).
	UpdateWarehouseCredential(ctx context.Context, lakekeeperURL, token, warehouseID string, s3 core.S3Config) error
	// DeleteWarehouse removes a warehouse; one already gone is not an error.
	DeleteWarehouse(ctx context.Context, lakekeeperURL, token, warehouseID string) error
	// ListNamespaces returns the warehouse's top-level namespaces.
	ListNamespaces(ctx context.Context, lakekeeperURL, token, warehouseID string) ([]core.CatalogNamespace, error)
}

// TokenProvider obtains access tokens from Casdoor.
type TokenProvider interface {
	// GetClientToken performs an OAuth2 client_credentials grant. issuer is
	// the Casdoor base URL to authenticate against; empty means the
	// provider's configured default endpoint (the platform's central
	// Casdoor). VM boxes pass their on-box Casdoor URL (Workspace.CasdoorIssuer).
	GetClientToken(ctx context.Context, issuer, clientID, clientSecret string) (string, error)
}

// CasdoorAppManager manages per-user Casdoor applications (service
// accounts) for OAuth2 client_credentials authentication.
type CasdoorAppManager interface {
	// AddApp creates a client-credentials application of org carrying tag
	// (the workspace's service-account tag) besides the adapter's own.
	AddApp(ctx context.Context, org, name, tag string) (*core.CasdoorApp, error)
	DeleteApp(ctx context.Context, org, name string) error
	ListApps(ctx context.Context, org string) ([]core.CasdoorApp, error)
	// SetAppSecret replaces the application's client secret with secret,
	// keeping everything else about it, and returns once the identity
	// provider stores the new one (the old one no longer works).
	// core.ErrUserNotFound when there is no such application.
	SetAppSecret(ctx context.Context, org, name, secret string) error
	// SetAppTokenLifetime sets how many hours the access tokens the
	// application issues live, keeping everything else about it.
	// core.ErrUserNotFound when there is no such application.
	SetAppTokenLifetime(ctx context.Context, org, name string, hours float64) error
	// AddAppTag adds tag to the application's tags, keeping the others and
	// everything else about it, and reports whether it wrote. Judged on the
	// application as read just before the write: nothing is written when it
	// carries any tag starting with exclusive, and one whose such tag is not
	// tag is core.ErrUserNotFound, as is an application org does not have.
	AddAppTag(ctx context.Context, org, name, tag, exclusive string) (bool, error)
	// ConfineApp confines the application's client pair to the token
	// endpoints (core.CasdoorApp.Confined), keeping everything else about
	// it, and reports whether it wrote. Judged on the application as read
	// just before the write: one whose only tag starting with ownerPrefix is
	// not owner is core.ErrUserNotFound, as is an application org does not
	// have; one already confined is not written.
	ConfineApp(ctx context.Context, org, name, owner, ownerPrefix string) (bool, error)
}

// AudienceUpdater manages the Lakekeeper OIDC audience list in Kubernetes
// (shared substrate only — VM boxes converge audiences with an on-box
// CronJob).
type AudienceUpdater interface {
	UpdateAudiences(ctx context.Context, namespace string, audiences []string) error
}
