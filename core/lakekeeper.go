package core

import "errors"

// ErrNamespaceExists means a namespace of that name (compared without case)
// already exists in the warehouse.
var ErrNamespaceExists = errors.New("namespace already exists")

// CatalogNamespace is a namespace in a Lakekeeper warehouse.
type CatalogNamespace struct {
	Name       string // top-level name
	ID         string // Lakekeeper's namespace id, for permissions
	Properties map[string]string
}

// Warehouse represents an Iceberg warehouse in Lakekeeper.
type Warehouse struct {
	ID string
	// Name is the warehouse's name in the catalog, fixed at create (the
	// workspace API's slug).
	Name string
	// DisplayName is the label the workspace API keeps beside it; Name when
	// none was set. Lakekeeper has no such field.
	DisplayName string
	// Version is the workspace API's version of the warehouse (its display
	// name row; 0 while it has none). Lakekeeper has no such field.
	Version int64
	// Storage is where the catalog says the warehouse keeps its files; nil
	// for a storage of another kind than S3.
	Storage *WarehouseStorage
	// CredentialFingerprint is the workspace API's fingerprint of the
	// storage credential it last set ("" when it set none): Lakekeeper never
	// returns the credential.
	CredentialFingerprint string
	// IsDefault marks the workspace's own warehouse (the workspace API's
	// resolution, not Lakekeeper's).
	IsDefault bool
}

// WarehouseStorage is a warehouse's S3 storage profile as Lakekeeper reports
// it: the half of core.S3Config the catalog keeps readable.
type WarehouseStorage struct {
	Bucket          string
	KeyPrefix       string
	Endpoint        string
	Region          string
	PathStyleAccess bool
	// StorageProvider is "aws", "cloudflare-r2" (an s3-compat flavour with an
	// R2 endpoint) or "s3-compat".
	StorageProvider string
	// CredentialDelegationMode is "vended", "remote-signing" or "none".
	CredentialDelegationMode string
	AssumeRoleARN            string
	// STSEndpoint is where the catalog asks for temporary keys when that is
	// not the storage itself: for R2, the signer beside the catalog
	// (docs/r2-temporary-keys.md). Empty for the storage's own STS.
	STSEndpoint string
}

// LakekeeperUser represents a user registered in Lakekeeper.
type LakekeeperUser struct {
	ID   string
	Name string
}

// WarehouseAssignment represents a single user-to-relation assignment on a warehouse.
type WarehouseAssignment struct {
	UserID   string // Lakekeeper principal ID (e.g. "oidc~admin/lk-acme-writer")
	Relation string // e.g. "describe", "select", "create", "modify", "ownership"
}

// CasdoorApp represents a per-user Casdoor application (service account).
type CasdoorApp struct {
	Name         string
	ClientID     string
	ClientSecret string
	// Organization is the Casdoor organization the application belongs to.
	Organization string
	// Tags are the application's Casdoor tags ("dcr" and the workspace's
	// service-account tag on one AddApp made).
	Tags []string
	// Confined reports whether its client pair is confined to the token
	// endpoints (Casdoor's "dcr" or "cimd" tag); one that is not acts as an
	// administrator of its organization.
	Confined bool
	// TokenLifetimeHours is how long the access tokens it issues live
	// (Casdoor's expireInHours).
	TokenLifetimeHours float64
}

// ServiceAccountTokenHours is the lifetime of a service account's access
// token. Its holder uses client credentials and asks for a new token when
// one expires, so a short lifetime costs one token request an hour, and
// bounds how long a token issued before a rotation keeps working:
// Lakekeeper checks a token's signature and expiry, never Casdoor.
const ServiceAccountTokenHours = 1
