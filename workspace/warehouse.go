package workspace

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"github.com/fairtier/workspace-api/core"
)

// warehouseNameRegex validates warehouse names: lowercase alphanumeric with hyphens, 1-63 chars.
var warehouseNameRegex = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)

// WarehouseService orchestrates warehouse management in Lakekeeper.
//
// A warehouse's name (the API's "slug") is its name in the catalog: a
// lowercase DNS label, fixed at create, the name a query engine attaches it
// under. Lakekeeper keeps nothing else about it that a person names, so the
// display name lives here (Labels, migration 000022); a warehouse without a
// label shows its name.
type WarehouseService struct {
	Workspaces Resolver
	Lakekeeper LakekeeperClient
	Tokens     TokenProvider
	// Labels keeps display names. Nil: every warehouse shows its name, and
	// a display name is neither stored nor changed.
	Labels WarehouseLabelStore
	// Fingerprints fingerprints the storage credentials this service sets,
	// which Lakekeeper never returns (secret_fingerprint.go). Nil records
	// none.
	Fingerprints *SecretFingerprints
	Logger       *slog.Logger
}

// WarehouseLabelStore keeps the display names of a workspace's warehouses,
// keyed by Lakekeeper's warehouse id. A label whose warehouse is gone from
// the catalog is never shown.
type WarehouseLabelStore interface {
	// ListWarehouseLabels returns warehouse id → its label.
	ListWarehouseLabels(ctx context.Context, customerSlug string) (map[string]WarehouseLabel, error)
	// SetWarehouseLabel stores the display name and the storage credential
	// fingerprint (w.CredentialFingerprint) of the warehouse with that id
	// and name, replacing a label another id left under the same name (a
	// warehouse deleted and created again outside this service), and returns
	// the version it left the warehouse at. When pre is set the label must
	// be at that version (0: there is none yet), or it is refused with
	// *ErrVersionConflict.
	SetWarehouseLabel(ctx context.Context, customerSlug string, w core.Warehouse, pre Precondition) (int64, error)
	// DeleteWarehouseLabel drops a warehouse's label; none is not an error.
	// When pre is set the label must be at that version (0: there is none),
	// or it is refused with *ErrVersionConflict.
	DeleteWarehouseLabel(ctx context.Context, customerSlug, id string, pre Precondition) error
}

// WarehouseLabel is what the workspace API keeps beside a warehouse: its
// display name, the fingerprint of the storage credential it last set, and
// the version of all three (resource_version.go). A warehouse with no label
// is at version 0.
type WarehouseLabel struct {
	DisplayName           string
	CredentialFingerprint string
	Version               int64
}

// WarehouseNames is what a create asks a new warehouse to be called.
type WarehouseNames struct {
	// Name (the API's slug) defaults to one derived from DisplayName, made
	// free with -2, -3 …; given, it must be a valid label.
	Name string
	// DisplayName defaults to the name.
	DisplayName string
}

// warehouseCatalog is a resolved workspace's catalog and the token to call it.
type warehouseCatalog struct {
	ws    *Workspace
	url   string
	token string
}

func (s *WarehouseService) catalog(ctx context.Context, callerID core.UserID) (*warehouseCatalog, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get customer: %w", err)
	}
	if ws.LakekeeperURL == "" {
		return nil, ErrCustomerNotProvisioned
	}
	token, err := s.Tokens.GetClientToken(ctx, ws.CasdoorIssuer, ws.OIDCClientID, ws.OIDCClientSecret)
	if err != nil {
		return nil, fmt.Errorf("get lakekeeper token: %w", err)
	}
	return &warehouseCatalog{ws: ws, url: ws.LakekeeperServiceURL(), token: token}, nil
}

// ListWarehouses returns all warehouses for the caller's customer.
func (s *WarehouseService) ListWarehouses(ctx context.Context, callerID core.UserID) ([]core.Warehouse, error) {
	c, err := s.catalog(ctx, callerID)
	if err != nil {
		return nil, err
	}
	return s.list(ctx, c)
}

// list is the catalog's warehouses with their display names.
func (s *WarehouseService) list(ctx context.Context, c *warehouseCatalog) ([]core.Warehouse, error) {
	warehouses, err := s.Lakekeeper.ListWarehouses(ctx, c.url, c.token)
	if err != nil {
		return nil, fmt.Errorf("list warehouses: %w", err)
	}
	labels := map[string]WarehouseLabel{}
	if s.Labels != nil {
		if labels, err = s.Labels.ListWarehouseLabels(ctx, c.ws.Slug); err != nil {
			return nil, fmt.Errorf("list warehouse labels: %w", err)
		}
	}
	def := defaultWarehouseName(c.ws)
	for i := range warehouses {
		l := labels[warehouses[i].ID]
		warehouses[i].DisplayName = cmp.Or(l.DisplayName, warehouses[i].Name)
		warehouses[i].Version = l.Version
		warehouses[i].CredentialFingerprint = l.CredentialFingerprint
		warehouses[i].IsDefault = warehouses[i].Name == def
	}
	return warehouses, nil
}

// defaultWarehouseName is the warehouse pipelines and transformations write
// to: the workspace's, "default" unless it names another.
func defaultWarehouseName(ws *Workspace) string {
	return cmp.Or(ws.LakekeeperWarehouse, "default")
}

// GetWarehouse returns one warehouse by id, or with id empty by name (its
// slug); ErrWarehouseNotFound when the catalog has none.
func (s *WarehouseService) GetWarehouse(ctx context.Context, callerID core.UserID, id, name string) (*core.Warehouse, error) {
	c, err := s.catalog(ctx, callerID)
	if err != nil {
		return nil, err
	}
	return s.get(ctx, c, id, name)
}

func (s *WarehouseService) get(ctx context.Context, c *warehouseCatalog, id, name string) (*core.Warehouse, error) {
	warehouses, err := s.list(ctx, c)
	if err != nil {
		return nil, err
	}
	for i := range warehouses {
		if w := &warehouses[i]; (id != "" && w.ID == id) || (id == "" && w.Name == name) {
			return w, nil
		}
	}
	return nil, ErrWarehouseNotFound
}

// WarehouseUpdateOption adds to what UpdateWarehouse changes.
type WarehouseUpdateOption func(*warehouseUpdate)

type warehouseUpdate struct{ credential *core.S3Config }

// WithStorageCredential rotates the warehouse's storage credential: the
// access key pair and, for R2 with vended credentials, the Cloudflare
// account and token of cred; its other fields are ignored, since the storage
// itself cannot change in place.
func WithStorageCredential(cred core.S3Config) WarehouseUpdateOption {
	return func(u *warehouseUpdate) { u.credential = &cred }
}

// UpdateWarehouse changes a warehouse in place: its display name (an empty
// one keeps it) and, WithStorageCredential, its storage credential.
// expectedName, when set, must be the warehouse's name, which never changes:
// a different one is refused and nothing is saved. pre, when set, must be its
// version (*ErrVersionConflict otherwise), also for an update that changes
// nothing.
//
// A rotation records the new credential's fingerprint against pre first,
// then hands the credential to the catalog; when the catalog refuses it, the
// fingerprint is put back over that write only. A rotation made while the
// catalog is unreachable is refused, and nothing changes.
func (s *WarehouseService) UpdateWarehouse(ctx context.Context, callerID core.UserID, id, displayName, expectedName string, pre Precondition, opts ...WarehouseUpdateOption) (*core.Warehouse, error) {
	u, err := warehouseUpdateOf(displayName, opts)
	if err != nil {
		return nil, err
	}
	c, err := s.catalog(ctx, callerID)
	if err != nil {
		return nil, err
	}
	w, err := s.warehouseToUpdate(ctx, c, id, expectedName, pre)
	if err != nil {
		return nil, err
	}
	// The display name is kept as given, as every resource's is; empty keeps
	// the current one.
	rename := displayName != "" && displayName != w.DisplayName
	if u.credential != nil {
		if err := s.rotateCredential(ctx, c, w, cmp.Or(displayName, w.DisplayName), *u.credential, pre); err != nil {
			return nil, err
		}
		return s.savedWarehouse(ctx, c, w.ID)
	}
	if !rename {
		return w, nil // nothing written: w is the stored warehouse
	}
	if s.Labels == nil {
		return nil, errors.New("warehouse display names are not stored on this server")
	}
	w.DisplayName = displayName
	if err := s.relabel(ctx, c.ws.Slug, w, pre); err != nil {
		return nil, err
	}
	return s.savedWarehouse(ctx, c, w.ID)
}

// savedWarehouse is a write's answer: the warehouse as stored, read back the
// way GetWarehouse reads it (the catalog's storage, the stored label and its
// version), so that every write answers with what a read then shows. The
// write is done when it is called; a failed read says so.
func (s *WarehouseService) savedWarehouse(ctx context.Context, c *warehouseCatalog, id string) (*core.Warehouse, error) {
	w, err := s.get(ctx, c, id, "")
	if err != nil {
		return nil, fmt.Errorf("warehouse saved, but reading it back failed: %w", err)
	}
	return w, nil
}

// warehouseUpdateOf applies the options, refusing half a key pair and a
// display name with whitespace around it. Only a display name the update
// sends is checked: an update writes the name only when it renames (a
// rotation alone keeps the stored one, also one saved before the rule).
func warehouseUpdateOf(displayName string, opts []WarehouseUpdateOption) (warehouseUpdate, error) {
	var u warehouseUpdate
	if msg := displayNameProblem(displayName); msg != "" {
		return u, &ErrInvalidName{Field: displayNameField, Msg: msg}
	}
	for _, o := range opts {
		o(&u)
	}
	if u.credential != nil && (u.credential.AccessKeyID == "" || u.credential.SecretAccessKey == "") {
		return u, ErrInvalidStorageCredential
	}
	return u, nil
}

// warehouseToUpdate reads the warehouse an update changes, refusing a slug
// change and a stale version.
func (s *WarehouseService) warehouseToUpdate(ctx context.Context, c *warehouseCatalog, id, expectedName string, pre Precondition) (*core.Warehouse, error) {
	w, err := s.get(ctx, c, id, "")
	if err != nil {
		return nil, err
	}
	if expectedName != "" && expectedName != w.Name {
		return nil, &ErrInvalidName{Field: "slug", Msg: nameChangeMsg("warehouse", w.Name)}
	}
	if err := pre.Check("warehouse", w.Version); err != nil {
		return nil, err
	}
	return w, nil
}

// rotateCredential is UpdateWarehouse with a new storage credential (and
// perhaps a display name): the label first, against pre, then the catalog,
// and the label back when the catalog refuses.
func (s *WarehouseService) rotateCredential(ctx context.Context, c *warehouseCatalog, w *core.Warehouse, displayName string, cred core.S3Config, pre Precondition) error {
	cred, err := credentialFor(w.Storage, cred)
	if err != nil {
		return err
	}
	before := *w
	if s.Labels != nil {
		w.DisplayName = displayName
		w.CredentialFingerprint = storageCredentialFingerprint(s.Fingerprints, cred)
		if err := s.relabel(ctx, c.ws.Slug, w, pre); err != nil {
			*w = before
			return err
		}
	}
	if err := s.Lakekeeper.UpdateWarehouseCredential(ctx, c.url, c.token, w.ID, cred); err != nil {
		if s.Labels != nil {
			if _, uerr := s.Labels.SetWarehouseLabel(ctx, c.ws.Slug, before, IfVersion(w.Version)); uerr != nil && s.Logger != nil {
				s.Logger.WarnContext(ctx, "put back warehouse credential fingerprint", "warehouse", w.ID, "err", uerr)
			}
		}
		*w = before
		return fmt.Errorf("update warehouse credential: %w", err)
	}
	return nil
}

// credentialFor fits a rotated credential to the warehouse's storage: its
// kind follows the delegation (an R2 token is only used with vended
// credentials), and an R2 warehouse that vends needs the Cloudflare account
// and token, or the catalog would get a plain key pair. A warehouse whose
// temporary keys come from an STS endpoint of its own (the R2 signer) takes
// the key pair alone: a Cloudflare account and token sent with it are
// dropped, so the catalog never holds a token it does not use.
func credentialFor(st *core.WarehouseStorage, cred core.S3Config) (core.S3Config, error) {
	if st == nil {
		return cred, nil
	}
	cred.CredentialDelegationMode = st.CredentialDelegationMode
	if st.StorageProvider == "cloudflare-r2" && st.CredentialDelegationMode == "vended" && st.STSEndpoint != "" {
		cred.STSEndpoint = st.STSEndpoint
		cred.CloudflareAccountID, cred.CloudflareAPIToken = "", ""
		return cred, nil
	}
	if st.StorageProvider == "cloudflare-r2" && cred.CredentialDelegationMode == "vended" &&
		(cred.CloudflareAccountID == "" || cred.CloudflareAPIToken == "") {
		return cred, ErrInvalidR2Credential
	}
	return cred, nil
}

// storageCredentialFingerprint is the read's fingerprint of a storage
// credential: the key pair and the R2 account and token together.
func storageCredentialFingerprint(f *SecretFingerprints, s3 core.S3Config) string {
	if s3.AccessKeyID == "" && s3.SecretAccessKey == "" && s3.CloudflareAPIToken == "" {
		return ""
	}
	raw, err := json.Marshal([]string{s3.AccessKeyID, s3.SecretAccessKey, s3.CloudflareAccountID, s3.CloudflareAPIToken})
	if err != nil {
		return ""
	}
	return f.Of("warehouse", "storage_credential", raw)
}

// DeleteWarehouse removes an empty warehouse from the catalog. Refused, and
// nothing deleted: the workspace's own warehouse (ErrWarehouseIsDefault), a
// warehouse with namespaces (ErrWarehouseNotEmpty), and one a catalog
// service account holds a role on (*ErrInUse, naming each). pre, when set,
// must be its version (*ErrVersionConflict otherwise). A warehouse already
// gone is not an error.
//
// The label goes first, conditional on the version: a rename or a rotation
// that landed since the read refuses the delete. When the catalog then
// refuses, the label is put back (at a new version).
func (s *WarehouseService) DeleteWarehouse(ctx context.Context, callerID core.UserID, id string, pre Precondition) error {
	c, err := s.catalog(ctx, callerID)
	if err != nil {
		return err
	}
	w, err := s.get(ctx, c, id, "")
	if errors.Is(err, ErrWarehouseNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := pre.Check("warehouse", w.Version); err != nil {
		return err
	}
	if err := s.checkDeletable(ctx, c, w); err != nil {
		return err
	}
	if s.Labels != nil {
		if err := s.Labels.DeleteWarehouseLabel(ctx, c.ws.Slug, w.ID, labelPrecondition(w, pre)); err != nil {
			return err
		}
	}
	if err := s.Lakekeeper.DeleteWarehouse(ctx, c.url, c.token, w.ID); err != nil {
		s.restoreLabel(ctx, c.ws.Slug, w)
		return fmt.Errorf("delete warehouse: %w", err)
	}
	return nil
}

// labelPrecondition is what the label's delete runs against: the version
// read, when the caller named one.
func labelPrecondition(w *core.Warehouse, pre Precondition) Precondition {
	if !pre.Set() {
		return Precondition{}
	}
	return IfVersion(w.Version)
}

// restoreLabel puts back the label of a warehouse the catalog would not
// delete.
func (s *WarehouseService) restoreLabel(ctx context.Context, slug string, w *core.Warehouse) {
	if s.Labels == nil || w.Version == 0 {
		return
	}
	if _, err := s.Labels.SetWarehouseLabel(ctx, slug, *w, IfVersion(0)); err != nil && s.Logger != nil {
		s.Logger.WarnContext(ctx, "put back warehouse label", "warehouse", w.ID, "err", err)
	}
}

// checkDeletable refuses a delete that would take something with it.
func (s *WarehouseService) checkDeletable(ctx context.Context, c *warehouseCatalog, w *core.Warehouse) error {
	if w.IsDefault {
		return ErrWarehouseIsDefault
	}
	namespaces, err := s.Lakekeeper.ListNamespaces(ctx, c.url, c.token, w.ID)
	if err != nil {
		return fmt.Errorf("list namespaces: %w", err)
	}
	if len(namespaces) > 0 {
		return ErrWarehouseNotEmpty
	}
	assignments, err := s.Lakekeeper.GetWarehouseAssignments(ctx, c.url, c.token, w.ID)
	if err != nil {
		return fmt.Errorf("get warehouse assignments: %w", err)
	}
	return InUse(warehouseUserDependants(c.ws.Slug, assignments))
}

// warehouseUserDependants are the catalog service accounts among a
// warehouse's assignments, each once, sorted by name. Only the name is known
// here (the principal), so it goes by the namespace alone: a principal there
// that is not the workspace's account still refuses the delete, which is the
// safe side.
func warehouseUserDependants(slug string, assignments []core.WarehouseAssignment) []Dependant {
	seen := map[string]bool{}
	var out []Dependant
	for _, a := range assignments {
		app, ok := strings.CutPrefix(a.UserID, "oidc~admin/")
		if !ok || !inAccountNamespace(slug, app) || seen[app] {
			continue
		}
		seen[app] = true
		name := displayName(slug, app)
		out = append(out, Dependant{Kind: DependantLakekeeperUser, ID: app, Slug: name, DisplayName: name})
	}
	slices.SortFunc(out, func(a, b Dependant) int { return strings.Compare(a.Slug, b.Slug) })
	return out
}

// relabel stores w's display name against pre and takes the version it
// left the warehouse at.
func (s *WarehouseService) relabel(ctx context.Context, customerSlug string, w *core.Warehouse, pre Precondition) error {
	version, err := s.Labels.SetWarehouseLabel(ctx, customerSlug, *w, pre)
	var conflict *ErrVersionConflict
	switch {
	case errors.As(err, &conflict):
		return err
	case err != nil:
		return fmt.Errorf("set warehouse display name: %w", err)
	}
	w.Version = version
	return nil
}

// CreateWarehouse creates a new warehouse in the caller's Lakekeeper instance.
// If customS3 is nil, the workspace's effective S3 config is used.
// If keyPrefix is empty, it defaults to the warehouse name.
func (s *WarehouseService) CreateWarehouse(ctx context.Context, callerID core.UserID, names WarehouseNames, keyPrefix string, customS3 *core.S3Config) (*core.Warehouse, error) {
	if err := validateCreateWarehouse(names, keyPrefix, customS3); err != nil {
		return nil, err
	}

	c, err := s.catalog(ctx, callerID)
	if err != nil {
		return nil, err
	}
	name, err := s.newWarehouseName(ctx, c, names)
	if err != nil {
		return nil, err
	}

	s3 := resolveWarehouseS3(c.ws, name, keyPrefix, customS3)

	warehouseName, err := s.Lakekeeper.CreateWarehouse(ctx, c.url, c.token, name, s3)
	if err != nil {
		return nil, fmt.Errorf("create warehouse: %w", err)
	}

	warehouseID, err := s.Lakekeeper.GetWarehouseID(ctx, c.url, c.token, warehouseName)
	if err != nil {
		return nil, fmt.Errorf("get warehouse ID: %w", err)
	}

	w := &core.Warehouse{
		ID: warehouseID, Name: warehouseName, DisplayName: cmp.Or(names.DisplayName, warehouseName),
		CredentialFingerprint: storageCredentialFingerprint(s.Fingerprints, s3),
	}
	s.labelNew(ctx, c.ws.Slug, w)
	return s.savedWarehouse(ctx, c, w.ID)
}

// labelNew stores a new warehouse's display name and credential
// fingerprint. The warehouse exists either way; a lost label shows its name
// and no fingerprint, and an update sets them again.
func (s *WarehouseService) labelNew(ctx context.Context, customerSlug string, w *core.Warehouse) {
	if s.Labels == nil || (w.DisplayName == w.Name && w.CredentialFingerprint == "") {
		return
	}
	version, err := s.Labels.SetWarehouseLabel(ctx, customerSlug, *w, Precondition{})
	if err != nil {
		if s.Logger != nil {
			s.Logger.WarnContext(ctx, "store warehouse display name", "warehouse", w.ID, "err", err)
		}
		w.DisplayName, w.CredentialFingerprint = w.Name, ""
		return
	}
	w.Version = version
}

// validateCreateWarehouse checks a create's names (a name or a display name
// to derive one from) and storage.
func validateCreateWarehouse(names WarehouseNames, keyPrefix string, customS3 *core.S3Config) error {
	if names.Name == "" && names.DisplayName == "" {
		return ErrInvalidWarehouseName
	}
	if msg := displayNameProblem(names.DisplayName); msg != "" {
		return &ErrInvalidName{Field: displayNameField, Msg: msg}
	}
	if names.Name != "" {
		if err := validateWarehouseName(names.Name); err != nil {
			return err
		}
	}
	return validateWarehouseStorage(keyPrefix, customS3)
}

// newWarehouseName settles a new warehouse's name: the given one, refused
// when the catalog has it, else one derived from the display name and made
// free against the catalog's.
func (s *WarehouseService) newWarehouseName(ctx context.Context, c *warehouseCatalog, names WarehouseNames) (string, error) {
	existing, err := s.Lakekeeper.ListWarehouses(ctx, c.url, c.token)
	if err != nil {
		return "", fmt.Errorf("list warehouses: %w", err)
	}
	taken := func(n string) bool {
		return slices.ContainsFunc(existing, func(w core.Warehouse) bool { return w.Name == n })
	}
	if names.Name != "" {
		if taken(names.Name) {
			return "", ErrWarehouseAlreadyExists
		}
		return names.Name, nil
	}
	name, msg := newResourceName("", names.DisplayName, "warehouse", "warehouse", taken)
	if msg != "" {
		return "", &ErrInvalidName{Field: "slug", Msg: msg}
	}
	return name, nil
}

// validateWarehouseStorage validates the key prefix and the client-supplied
// S3 config, when set.
func validateWarehouseStorage(keyPrefix string, customS3 *core.S3Config) error {
	if keyPrefix != "" {
		if err := validateKeyPrefix(keyPrefix); err != nil {
			return err
		}
	}
	if customS3 != nil {
		if err := validateS3Endpoint(customS3.Endpoint); err != nil {
			return err
		}
	}
	return nil
}

// validateS3Endpoint bounds a client-supplied S3 endpoint. Lakekeeper — not
// this service — will sign and send requests to it, so without a check any
// Console user could point the workspace's catalog at a link-local metadata
// service or another host inside the deployment's network. Empty is fine
// (Lakekeeper falls back to the region's real S3). This is a cheap syntactic
// gate, not a resolver: a public hostname that resolves privately is out of
// scope here.
func validateS3Endpoint(endpoint string) error {
	if endpoint == "" {
		return nil
	}
	u, err := url.Parse(endpoint)
	if err != nil || !isBareS3URL(u) || !isPublicS3Host(u.Hostname()) {
		return ErrInvalidS3Endpoint
	}
	return nil
}

// isBareS3URL reports whether u is a plain http(s) origin — no userinfo,
// path, query, or fragment.
func isBareS3URL(u *url.URL) bool {
	if u.Scheme != "http" && u.Scheme != "https" {
		return false
	}
	return u.User == nil && (u.Path == "" || u.Path == "/") &&
		u.RawQuery == "" && u.Fragment == ""
}

// isPublicS3Host reports whether host is plausibly a public S3 endpoint
// rather than something inside the deployment's own network.
func isPublicS3Host(host string) bool {
	if host == "" {
		return false
	}
	if ip := net.ParseIP(host); ip != nil {
		return !isInternalIP(ip)
	}
	// A trailing dot is the same name, fully qualified: "minio." is "minio".
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	// Single-label names ("minio", "localhost") and reserved internal
	// suffixes only ever address the deployment's own network — Kubernetes
	// service names included, which resolve short of the cluster domain
	// ("minio.default.svc") through the pod's search list.
	if !strings.Contains(host, ".") {
		return false
	}
	for _, suffix := range []string{".localhost", ".local", ".internal", ".svc", ".home.arpa"} {
		if strings.HasSuffix(host, suffix) {
			return false
		}
	}
	if strings.Contains(host, ".svc.") {
		return false
	}
	// A public name ends in an alphabetic top-level domain. One that ends in
	// digits or hex ("127.1", "0x7f.1", "0177.0.0.1") is an inet_aton
	// spelling of an address, which a resolver turns into an IP the check
	// above never saw.
	return isAlphaTLD(host[strings.LastIndexByte(host, '.')+1:])
}

// isAlphaTLD reports whether a top-level domain label is a real one's shape:
// letters only, or an internationalized (xn--) label.
func isAlphaTLD(tld string) bool {
	if strings.HasPrefix(tld, "xn--") {
		return len(tld) > len("xn--")
	}
	if len(tld) < 2 {
		return false
	}
	for _, c := range tld {
		if c < 'a' || c > 'z' {
			return false
		}
	}
	return true
}

// sharedAddressSpace is 100.64.0.0/10 (RFC 6598): carrier-grade NAT, and the
// range overlay networks such as Tailscale hand out — never a public endpoint.
var sharedAddressSpace = &net.IPNet{IP: net.IPv4(100, 64, 0, 0), Mask: net.CIDRMask(10, 32)}

// isInternalIP reports whether ip cannot be a public S3 endpoint address:
// loopback, RFC 1918 / unique-local, shared (RFC 6598), link-local (which
// covers the cloud metadata service), multicast, or unspecified.
func isInternalIP(ip net.IP) bool { return IsInternalIP(ip) }

// IsInternalIP is isInternalIP for an adapter that checks an address at
// connection time (package webhook), so the rule a save checks and the rule
// a connection checks are the same one.
func IsInternalIP(ip net.IP) bool {
	return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() ||
		sharedAddressSpace.Contains(ip)
}

// isPublicHTTPURL reports whether raw is an http(s) URL whose host is
// plausibly public (isPublicS3Host): what a source's config may send the
// worker to. A syntactic gate, like validateS3Endpoint: a public name that
// resolves to a private address is the worker's egress policy's to stop.
func isPublicHTTPURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return false
	}
	return isPublicS3Host(u.Hostname())
}

// resolveWarehouseS3 resolves the S3 config for a new warehouse: use customS3 if
// provided, otherwise inherit from the workspace, then apply the key-prefix for
// data isolation within the bucket (defaulting to the warehouse name).
func resolveWarehouseS3(ws *Workspace, name, keyPrefix string, customS3 *core.S3Config) core.S3Config {
	var s3 core.S3Config
	if customS3 != nil {
		s3 = *customS3
	} else {
		s3 = ws.EffectiveS3
	}
	if keyPrefix == "" {
		keyPrefix = name
	}
	s3.KeyPrefix = keyPrefix
	return s3
}

func validateWarehouseName(name string) error {
	if len(name) == 0 || len(name) > 63 {
		return ErrInvalidWarehouseName
	}
	if !warehouseNameRegex.MatchString(name) {
		return ErrInvalidWarehouseName
	}
	return nil
}

func validateKeyPrefix(prefix string) error {
	if len(prefix) > 63 {
		return ErrInvalidKeyPrefix
	}
	if !warehouseNameRegex.MatchString(prefix) {
		return ErrInvalidKeyPrefix
	}
	return nil
}
