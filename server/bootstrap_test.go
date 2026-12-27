package server

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

// TestBootstrapLeaksNoSecret is the guard behind serving this document
// unauthenticated.
//
// It fills EVERY string in a Workspace — including the nested S3 config — with
// a sentinel naming the field it came from, renders the document, and asserts
// that only sentinels from the public allowlist survive. So a field added to
// Workspace later and wired into the bootstrap fails here by default, whatever
// it is called: the test does not try to guess which names are secret, it
// requires each exposed field to be listed on purpose.
func TestBootstrapLeaksNoSecret(t *testing.T) {
	// The fields a caller with no token is allowed to learn. Every one is
	// public by construction — see the WorkspaceBootstrap doc comment.
	public := map[string]bool{
		"Slug":                true,
		"CustomerDomain":      true,
		"CasdoorIssuer":       true,
		"CasdoorOrg":          true,
		"LakekeeperURL":       true,
		"LakekeeperWarehouse": true,
		"RillURL":             true,
		"CubeURL":             true,
		"DuckFlightURL":       true,
		"GiteaWebURL":         true,
	}

	var ws workspace.Workspace
	sentinels := fillStrings(reflect.ValueOf(&ws).Elem(), "")
	// Rill/Cube URLs only travel while the app is enabled; enable both so
	// their sentinels must appear (and everything else still must not).
	ws.RillEnabled, ws.CubeEnabled = true, true

	doc := BootstrapFromWorkspace(&ws, "console-client-id", true, true)
	encoded, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal bootstrap: %v", err)
	}
	body := string(encoded)

	for path, sentinel := range sentinels {
		leaked := strings.Contains(body, sentinel)
		switch {
		case public[path] && !leaked:
			t.Errorf("public field %s is missing from the bootstrap document", path)
		case !public[path] && leaked:
			t.Errorf("field %s leaks into the unauthenticated bootstrap document: %s", path, body)
		}
	}
}

// fillStrings sets every string field reachable from v to a unique sentinel
// and returns them keyed by field path. Nested structs are walked so the S3
// credentials are covered too.
func fillStrings(v reflect.Value, prefix string) map[string]string {
	out := make(map[string]string)
	t := v.Type()
	for i := range t.NumField() {
		field := t.Field(i)
		if !field.IsExported() {
			continue
		}
		path := field.Name
		if prefix != "" {
			path = prefix + "." + field.Name
		}
		fv := v.Field(i)
		switch fv.Kind() {
		case reflect.String:
			sentinel := fmt.Sprintf("SENTINEL-%s-VALUE", path)
			fv.SetString(sentinel)
			out[path] = sentinel
		case reflect.Struct:
			maps.Copy(out, fillStrings(fv, path))
		}
	}
	return out
}

func TestBootstrapCapabilities(t *testing.T) {
	ws := &workspace.Workspace{
		Slug:          "acme",
		CasdoorIssuer: "https://auth.customer-acme.fairtier.com",
		RillEnabled:   true,
		// CubeEnabled stays false, DuckFlightURL empty.
	}

	doc := BootstrapFromWorkspace(ws, "console", false, false)

	if doc.Capabilities.ControlPlane {
		t.Error("a box must never advertise a control plane")
	}
	if !doc.Capabilities.Rill {
		t.Error("rill capability should follow RillEnabled")
	}
	if doc.Capabilities.Cube || doc.Capabilities.DuckFlight ||
		doc.Capabilities.FileDrop || doc.Capabilities.GoogleOAuth {
		t.Errorf("unconfigured surfaces must not be advertised: %+v", doc.Capabilities)
	}
}

// The Console renders one source tile per DuckDB extension this box accepts,
// so the document has to carry the allowlist itself — not a boolean saying
// duckdb pipelines exist. A Console offering a tile the box would refuse on
// save is exactly the four-legged parity problem this field prevents.
func TestBootstrapCarriesDuckDBAllowlist(t *testing.T) {
	doc := BootstrapFromWorkspace(&workspace.Workspace{Slug: "acme"}, "console", false, false)

	got := doc.Capabilities.DuckDBExtensions
	if !reflect.DeepEqual(got, workspace.DuckDBExtensions()) {
		t.Errorf("duckdb_extensions = %v, want the allowlist %v", got, workspace.DuckDBExtensions())
	}
	if len(got) == 0 {
		t.Fatal("the allowlist is empty; the Console would offer no duckdb tile at all")
	}
	if !sort.StringsAreSorted(got) {
		t.Errorf("duckdb_extensions = %v, want a stable (sorted) order", got)
	}
}

// The endpoint URLs of the optional apps must follow their enablement: a
// disabled app's URL still sits on the Workspace (env defaults fill it), and
// publishing it would advertise an endpoint nothing serves.
func TestBootstrapEndpointsFollowEnablement(t *testing.T) {
	ws := &workspace.Workspace{
		Slug:        "acme",
		RillEnabled: true,
		RillURL:     "https://rill.customer-acme.example.com",
		// CubeEnabled stays false.
		CubeURL: "https://cube.customer-acme.example.com",
	}

	doc := BootstrapFromWorkspace(ws, "console", false, false)

	if doc.RillURL != ws.RillURL {
		t.Errorf("RillURL = %q, want %q (rill is enabled)", doc.RillURL, ws.RillURL)
	}
	if doc.CubeURL != "" {
		t.Errorf("CubeURL = %q, want empty (cube is disabled)", doc.CubeURL)
	}
}

// The Console reads this document before it can authenticate, so the handler
// must answer without a token and in the shape the Console parses.
func TestBootstrapHandlerServesJSONUnauthenticated(t *testing.T) {
	doc := BootstrapFromWorkspace(&workspace.Workspace{
		Slug:           "acme",
		CustomerDomain: "customer-acme.fairtier.com",
		CasdoorIssuer:  "https://auth.customer-acme.fairtier.com",
		CasdoorOrg:     "acme",
	}, "console", true, false)

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/.well-known/fairtier-workspace", nil)
	WorkspaceBootstrapHandler(nil, doc).ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}

	var got map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	for _, key := range []string{"slug", "customer_domain", "casdoor_issuer", "casdoor_org", "console_client_id", "lakekeeper_url", "lakekeeper_warehouse", "duckflight_url", "capabilities"} {
		if _, ok := got[key]; !ok {
			t.Errorf("bootstrap document is missing %q: %s", key, rec.Body.String())
		}
	}
}

// MCP is advertised only once the wiring says so, and then with its URL; a
// document without it keeps the field false and the URL out, so a Console
// can tell "not enabled" from an older box that never sends the field.
func TestBootstrapAdvertisesMCP(t *testing.T) {
	doc := BootstrapFromWorkspace(&workspace.Workspace{Slug: "acme"}, "console", false, false)
	encoded, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if doc.Capabilities.MCP || strings.Contains(string(encoded), "mcp_url") {
		t.Errorf("MCP advertised while not enabled: %s", encoded)
	}
	if !strings.Contains(string(encoded), `"mcp":false`) {
		t.Errorf("capabilities.mcp missing, want an explicit false: %s", encoded)
	}

	doc.AdvertiseMCP("https://api.customer-acme.example.com/mcp")
	var got struct {
		MCPURL       string `json:"mcp_url"`
		Capabilities struct {
			MCP bool `json:"mcp"`
		} `json:"capabilities"`
	}
	encoded, err = json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatal(err)
	}
	if !got.Capabilities.MCP || got.MCPURL != "https://api.customer-acme.example.com/mcp" {
		t.Errorf("enabled MCP not advertised: %s", encoded)
	}
}

// OAuth sign-in to /mcp is advertised with its clients only once the wiring
// says so; until then the flag is an explicit false and the list is absent.
func TestBootstrapAdvertisesMCPOAuth(t *testing.T) {
	doc := BootstrapFromWorkspace(&workspace.Workspace{Slug: "acme"}, "console", false, false)
	doc.AdvertiseMCP("https://api.customer-acme.example.com/mcp")
	encoded, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"mcp_oauth":false`) || strings.Contains(string(encoded), "mcp_oauth_clients") {
		t.Errorf("OAuth advertised while not accepted: %s", encoded)
	}

	clients := []string{"https://claude.ai/oauth/mcp-oauth-client-metadata"}
	doc.AdvertiseMCPOAuth(clients)
	clients[0] = "mutated"
	var got struct {
		Clients      []string `json:"mcp_oauth_clients"`
		Capabilities struct {
			MCPOAuth bool `json:"mcp_oauth"`
		} `json:"capabilities"`
	}
	encoded, err = json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(encoded, &got); err != nil {
		t.Fatal(err)
	}
	if !got.Capabilities.MCPOAuth || len(got.Clients) != 1 || got.Clients[0] != "https://claude.ai/oauth/mcp-oauth-client-metadata" {
		t.Errorf("OAuth not advertised with its clients: %s", encoded)
	}
}

// The token capability is an explicit false until the wiring says the token
// service is served, independent of MCP.
func TestBootstrapAdvertisesAccessTokens(t *testing.T) {
	doc := BootstrapFromWorkspace(&workspace.Workspace{Slug: "acme"}, "console", false, false)
	encoded, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"access_tokens":false`) {
		t.Errorf("capabilities.access_tokens missing, want an explicit false: %s", encoded)
	}
	doc.AdvertiseAccessTokens()
	encoded, err = json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(encoded), `"access_tokens":true`) || !strings.Contains(string(encoded), `"mcp":false`) {
		t.Errorf("tokens without MCP not advertised as such: %s", encoded)
	}
}

// A commit links to the box's Gitea only with both halves of the address, and
// the owner travels only beside the web address it completes.
func TestBootstrapGiteaWebAddress(t *testing.T) {
	doc := BootstrapFromWorkspace(&workspace.Workspace{Slug: "acme", GiteaWebURL: "https://git.example.com", GiteaURL: "http://gitea:3000"}, "console", false, false)
	doc.AdvertiseGiteaOwner("owner")
	body, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if got["gitea_web_url"] != "https://git.example.com" || got["gitea_owner"] != "owner" {
		t.Errorf("gitea_web_url, gitea_owner = %v, %v; want the web address and the owner", got["gitea_web_url"], got["gitea_owner"])
	}
	if strings.Contains(string(body), "gitea:3000") {
		t.Errorf("the dial address must never be advertised: %s", body)
	}

	bare := BootstrapFromWorkspace(&workspace.Workspace{Slug: "acme"}, "console", false, false)
	bare.AdvertiseGiteaOwner("owner")
	body, err = json.Marshal(bare)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), "gitea_") {
		t.Errorf("without a web address neither field travels: %s", body)
	}
}
