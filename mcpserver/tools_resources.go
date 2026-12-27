package mcpserver

import (
	"context"
	"strings"

	"connectrpc.com/connect"

	connectionv1 "github.com/fairtier/workspace-api/proto/connection/v1"
	warehousev1 "github.com/fairtier/workspace-api/proto/warehouse/v1"
)

// The workspace's connections and warehouses, read only. No tool creates,
// changes or deletes one, and what they hold of a credential (a token, a
// storage key, their fingerprints) is never part of the answer; a
// connection's granting account email stays out too, also where it is the
// display name (a connection's default one). Its slug, which a pipeline
// file's connection: line names and the repo tools read anyway, is shown as
// it is, and a default one is derived from that email.

const listConnectionsDesc = `List the workspace's connections: authorizations a person granted in the Console (a Google account today) that pipelines use instead of credentials of their own. Shows each one's id, name (what the Console shows; empty while it is the granting account's email, the default), slug (what a pipeline file's connection: line names), type, status, created_at and version. No credential or account email is ever shown; a person creates, reconnects and deletes connections in the Console.`

const listWarehousesDesc = `List the workspace's warehouses: the catalogs its Iceberg tables live in. Shows each one's id, name (what the Console shows), slug (the catalog name a query engine attaches it under), the kind of storage it keeps its files on (type: AWS, CLOUDFLARE_R2 or S3_COMPAT), is_default (the one pipelines and transformations write to) and version. No storage credential is ever shown; a person manages warehouses in the Console.`

type connectionSummary struct {
	ID string `json:"id"`
	// Name is empty while the display name is the granting account's email.
	Name string `json:"name"`
	Slug string `json:"slug"`
	// Type is the provider: "google" today.
	Type      string `json:"type"`
	Status    string `json:"status"`
	CreatedAt string `json:"created_at,omitempty"`
	Version   string `json:"version,omitempty"`
}

type listConnectionsOut struct {
	Connections []connectionSummary `json:"connections"`
}

func listConnections(ctx context.Context, b Backends, _ struct{}) (listConnectionsOut, error) {
	resp, err := b.Connections.ListConnections(ctx, connect.NewRequest(&connectionv1.ListConnectionsRequest{}))
	if err != nil {
		return listConnectionsOut{}, err
	}
	out := listConnectionsOut{Connections: make([]connectionSummary, 0, len(resp.Msg.GetConnections()))}
	for _, c := range resp.Msg.GetConnections() {
		out.Connections = append(out.Connections, connectionSummary{
			ID: c.GetId(), Name: connectionName(c), Slug: c.GetSlug(), Type: c.GetType(),
			Status: c.GetStatus(), CreatedAt: c.GetCreatedAt(), Version: c.GetVersion(),
		})
	}
	return out, nil
}

// connectionName is the display name, or "" while it is the granting
// account's email (a connection's default name).
func connectionName(c *connectionv1.Connection) string {
	if c.GetEmail() != "" && strings.EqualFold(strings.TrimSpace(c.GetDisplayName()), c.GetEmail()) {
		return ""
	}
	return c.GetDisplayName()
}

type warehouseSummary struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Slug string `json:"slug"`
	// Type is the storage's kind (AWS, CLOUDFLARE_R2, S3_COMPAT); empty when
	// the catalog reports storage of another kind than S3.
	Type      string `json:"type,omitempty"`
	IsDefault bool   `json:"is_default"`
	Version   string `json:"version,omitempty"`
}

type listWarehousesOut struct {
	Warehouses []warehouseSummary `json:"warehouses"`
}

func listWarehouses(ctx context.Context, b Backends, _ struct{}) (listWarehousesOut, error) {
	resp, err := b.Warehouses.ListWarehouses(ctx, connect.NewRequest(&warehousev1.ListWarehousesRequest{}))
	if err != nil {
		return listWarehousesOut{}, err
	}
	out := listWarehousesOut{Warehouses: make([]warehouseSummary, 0, len(resp.Msg.GetWarehouses()))}
	for _, w := range resp.Msg.GetWarehouses() {
		out.Warehouses = append(out.Warehouses, warehouseSummary{
			ID: w.GetId(), Name: w.GetDisplayName(), Slug: w.GetSlug(), Type: storageType(w.GetStorage()),
			IsDefault: w.GetIsDefault(), Version: w.GetVersion(),
		})
	}
	return out, nil
}

// storageType names a warehouse's storage kind without the enum's prefix.
func storageType(s *warehousev1.WarehouseStorage) string {
	p := s.GetStorageProvider()
	if p == warehousev1.StorageProvider_STORAGE_PROVIDER_UNSPECIFIED {
		return ""
	}
	return strings.TrimPrefix(p.String(), "STORAGE_PROVIDER_")
}
