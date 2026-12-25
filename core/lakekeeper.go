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
}
