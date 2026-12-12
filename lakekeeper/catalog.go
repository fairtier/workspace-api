package lakekeeper

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/fairtier/workspace-api/core"
)

// The calls behind transformation schemas (workspace.TransformationCatalog):
// roles, namespaces and namespace grants. Raw HTTP like CreateNamespace, so
// that the requests are exactly those of the Lakekeeper version a machine runs
// (0.12): the Iceberg REST catalog half isn't in the SDK at all, and the
// management half's role and permission models trail the server.

// errNotFound is a 404 from do.
var errNotFound = errors.New("not found")

// errConflict is a 409 from do.
var errConflict = errors.New("conflict")

// pageSize asks for large pages; the loops below follow next-page-token anyway.
const pageSize = "1000"

// do sends one request and decodes a 2xx JSON answer into out (when not nil).
func (c *Client) do(ctx context.Context, method, rawURL, token string, body, out any) error {
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("marshal: %w", err)
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, reader)
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("x-project-id", defaultProjectID)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()

	if err := statusError(resp); err != nil {
		return err
	}
	if out == nil || resp.StatusCode == http.StatusNoContent {
		return nil
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("decode answer: %w", err)
	}
	return nil
}

// statusError turns a non-2xx answer into an error.
func statusError(resp *http.Response) error {
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return errNotFound
	case resp.StatusCode == http.StatusConflict:
		return errConflict
	case resp.StatusCode < 200 || resp.StatusCode > 299:
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}

func base(lakekeeperURL string) string { return strings.TrimRight(lakekeeperURL, "/") }

// withPage adds a page token to a URL that already has a query.
func withPage(u, page string) string {
	if page == "" {
		return u
	}
	return u + "&pageToken=" + url.QueryEscape(page)
}

type role struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// EnsureRole returns the id of the project role with this name (compared
// without case, as Lakekeeper does), creating it when there is none. A
// concurrent creation (409) is read back.
// GET/POST /management/v1/role
func (c *Client) EnsureRole(ctx context.Context, lakekeeperURL, token, name, description string) (string, error) {
	if id, err := c.findRole(ctx, lakekeeperURL, token, name); err != nil || id != "" {
		return id, err
	}
	var created role
	err := c.do(ctx, http.MethodPost, base(lakekeeperURL)+"/management/v1/role", token,
		map[string]string{"name": name, "description": description}, &created)
	if errors.Is(err, errConflict) {
		id, err := c.findRole(ctx, lakekeeperURL, token, name)
		if err == nil && id == "" {
			err = fmt.Errorf("role %q exists but is not listed", name)
		}
		return id, err
	}
	if err != nil {
		return "", fmt.Errorf("create role %q: %w", name, err)
	}
	return created.ID, nil
}

func (c *Client) findRole(ctx context.Context, lakekeeperURL, token, name string) (string, error) {
	page := ""
	for {
		var answer struct {
			Roles []role `json:"roles"`
			Next  string `json:"next-page-token"`
		}
		u := withPage(base(lakekeeperURL)+"/management/v1/role?pageSize="+pageSize, page)
		if err := c.do(ctx, http.MethodGet, u, token, nil, &answer); err != nil {
			return "", fmt.Errorf("list roles: %w", err)
		}
		for _, r := range answer.Roles {
			if strings.EqualFold(r.Name, name) {
				return r.ID, nil
			}
		}
		// Lakekeeper hands out a token even on the last page; an empty page
		// ends the walk.
		if answer.Next == "" || len(answer.Roles) == 0 {
			return "", nil
		}
		page = answer.Next
	}
}

// ListNamespaces returns the warehouse's top-level namespaces with their ids.
// GET /catalog/v1/<warehouse>/namespaces?returnUuids=true
func (c *Client) ListNamespaces(ctx context.Context, lakekeeperURL, token, warehouseID string) ([]core.CatalogNamespace, error) {
	var out []core.CatalogNamespace
	page := ""
	for {
		var answer struct {
			Namespaces [][]string `json:"namespaces"`
			UUIDs      []string   `json:"namespace-uuids"`
			Next       string     `json:"next-page-token"`
		}
		u := withPage(base(lakekeeperURL)+"/catalog/v1/"+url.PathEscape(warehouseID)+"/namespaces?returnUuids=true&pageSize="+pageSize, page)
		if err := c.do(ctx, http.MethodGet, u, token, nil, &answer); err != nil {
			return nil, fmt.Errorf("list namespaces: %w", err)
		}
		if len(answer.UUIDs) != len(answer.Namespaces) {
			return nil, fmt.Errorf("list namespaces: %d names but %d ids", len(answer.Namespaces), len(answer.UUIDs))
		}
		for i, ns := range answer.Namespaces {
			if len(ns) != 1 {
				continue
			}
			out = append(out, core.CatalogNamespace{Name: ns[0], ID: answer.UUIDs[i]})
		}
		if answer.Next == "" || len(answer.Namespaces) == 0 {
			return out, nil
		}
		page = answer.Next
	}
}

// GetNamespace returns a top-level namespace with its properties, or nil when
// there is none.
// GET /catalog/v1/<warehouse>/namespaces/<name>
func (c *Client) GetNamespace(ctx context.Context, lakekeeperURL, token, warehouseID, name string) (*core.CatalogNamespace, error) {
	var answer struct {
		Namespace  []string          `json:"namespace"`
		Properties map[string]string `json:"properties"`
	}
	u := base(lakekeeperURL) + "/catalog/v1/" + url.PathEscape(warehouseID) + "/namespaces/" + url.PathEscape(name)
	err := c.do(ctx, http.MethodGet, u, token, nil, &answer)
	if errors.Is(err, errNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get namespace %q: %w", name, err)
	}
	id := answer.Properties["namespace_id"]
	if id == "" {
		return nil, fmt.Errorf("get namespace %q: the catalog returned no namespace_id", name)
	}
	ns := &core.CatalogNamespace{Name: name, ID: id, Properties: answer.Properties}
	if len(answer.Namespace) == 1 {
		ns.Name = answer.Namespace[0]
	}
	return ns, nil
}

// CreateNamespaceWithProperties creates a top-level namespace.
// core.ErrNamespaceExists when one of that name exists (409).
// POST /catalog/v1/<warehouse>/namespaces
func (c *Client) CreateNamespaceWithProperties(ctx context.Context, lakekeeperURL, token, warehouseID, name string, properties map[string]string) error {
	body := map[string]any{"namespace": []string{name}, "properties": properties}
	err := c.do(ctx, http.MethodPost, base(lakekeeperURL)+"/catalog/v1/"+url.PathEscape(warehouseID)+"/namespaces", token, body, nil)
	if errors.Is(err, errConflict) {
		return core.ErrNamespaceExists
	}
	if err != nil {
		return fmt.Errorf("create namespace %q: %w", name, err)
	}
	return nil
}

// SetNamespaceProperties sets properties on a top-level namespace.
// POST /catalog/v1/<warehouse>/namespaces/<name>/properties
func (c *Client) SetNamespaceProperties(ctx context.Context, lakekeeperURL, token, warehouseID, name string, updates map[string]string) error {
	u := base(lakekeeperURL) + "/catalog/v1/" + url.PathEscape(warehouseID) + "/namespaces/" + url.PathEscape(name) + "/properties"
	if err := c.do(ctx, http.MethodPost, u, token, map[string]any{"updates": updates, "removals": []string{}}, nil); err != nil {
		return fmt.Errorf("set properties of namespace %q: %w", name, err)
	}
	return nil
}

// ListTabulars returns the names of the tables and views in a namespace.
// GET /catalog/v1/<warehouse>/namespaces/<name>/{tables,views}
func (c *Client) ListTabulars(ctx context.Context, lakekeeperURL, token, warehouseID, namespace string) ([]string, error) {
	var out []string
	for _, kind := range []string{"tables", "views"} {
		page := ""
		for {
			var answer struct {
				Identifiers []struct {
					Name string `json:"name"`
				} `json:"identifiers"`
				Next string `json:"next-page-token"`
			}
			u := withPage(base(lakekeeperURL)+"/catalog/v1/"+url.PathEscape(warehouseID)+"/namespaces/"+url.PathEscape(namespace)+"/"+kind+"?pageSize="+pageSize, page)
			if err := c.do(ctx, http.MethodGet, u, token, nil, &answer); err != nil {
				return nil, fmt.Errorf("list %s of %q: %w", kind, namespace, err)
			}
			for _, id := range answer.Identifiers {
				out = append(out, id.Name)
			}
			if answer.Next == "" || len(answer.Identifiers) == 0 {
				break
			}
			page = answer.Next
		}
	}
	return out, nil
}

type assignment struct {
	Type string `json:"type"`
	User string `json:"user,omitempty"`
	Role string `json:"role,omitempty"`
}

func namespaceAssignmentsURL(lakekeeperURL, namespaceID string) string {
	return base(lakekeeperURL) + "/management/v1/permissions/namespace/" + url.PathEscape(namespaceID) + "/assignments"
}

// RoleHasMembers reports whether anyone is an assignee of the role.
// GET /management/v1/permissions/role/<id>/assignments
func (c *Client) RoleHasMembers(ctx context.Context, lakekeeperURL, token, roleID string) (bool, error) {
	var answer struct {
		Assignments []assignment `json:"assignments"`
	}
	u := base(lakekeeperURL) + "/management/v1/permissions/role/" + url.PathEscape(roleID) + "/assignments"
	if err := c.do(ctx, http.MethodGet, u, token, nil, &answer); err != nil {
		return false, fmt.Errorf("read members of role %s: %w", roleID, err)
	}
	for _, a := range answer.Assignments {
		if a.Type == "assignee" {
			return true, nil
		}
	}
	return false, nil
}

// RoleNamespaceGrants returns the relations a role holds on a namespace.
// GET /management/v1/permissions/namespace/<id>/assignments
func (c *Client) RoleNamespaceGrants(ctx context.Context, lakekeeperURL, token, namespaceID, roleID string) ([]string, error) {
	var answer struct {
		Assignments []assignment `json:"assignments"`
	}
	if err := c.do(ctx, http.MethodGet, namespaceAssignmentsURL(lakekeeperURL, namespaceID), token, nil, &answer); err != nil {
		return nil, fmt.Errorf("read grants of namespace %s: %w", namespaceID, err)
	}
	var out []string
	for _, a := range answer.Assignments {
		if a.Role == roleID {
			out = append(out, a.Type)
		}
	}
	return out, nil
}

// ChangeRoleNamespaceGrants adds and removes relations of a role on a
// namespace in one write.
// POST /management/v1/permissions/namespace/<id>/assignments
func (c *Client) ChangeRoleNamespaceGrants(ctx context.Context, lakekeeperURL, token, namespaceID, roleID string, add, remove []string) error {
	writes, deletes := []assignment{}, []assignment{}
	for _, t := range add {
		writes = append(writes, assignment{Type: t, Role: roleID})
	}
	for _, t := range remove {
		deletes = append(deletes, assignment{Type: t, Role: roleID})
	}
	if len(writes)+len(deletes) == 0 {
		return nil
	}
	body := map[string]any{"writes": writes, "deletes": deletes}
	if err := c.do(ctx, http.MethodPost, namespaceAssignmentsURL(lakekeeperURL, namespaceID), token, body, nil); err != nil {
		return fmt.Errorf("change grants of namespace %s: %w", namespaceID, err)
	}
	return nil
}
