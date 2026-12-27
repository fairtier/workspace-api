package workspace_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"testing"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// keyedFingerprints is a keyed SecretFingerprints for tests.
func keyedFingerprints() *workspace.SecretFingerprints {
	return &workspace.SecretFingerprints{FP: plainFingerprinter{}, Keyed: true}
}

// plainFingerprinter hashes the joined parts: enough to tell values apart.
type plainFingerprinter struct{}

func (plainFingerprinter) Fingerprint(parts ...[]byte) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write(p)
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func TestSecretFingerprints(t *testing.T) {
	f := keyedFingerprints()
	a := f.Of("connection", "credentials", []byte(`{"refresh_token":"a"}`))
	if a == "" || len(a) > 32 {
		t.Fatalf("fingerprint %q: want one, at most 32 characters", a)
	}
	if a == f.Of("connection", "credentials", []byte(`{"refresh_token":"b"}`)) {
		t.Error("two values, one fingerprint")
	}
	for _, empty := range []string{"", "{}", " null "} {
		if got := f.Of("connection", "credentials", []byte(empty)); got != "" {
			t.Errorf("%q has fingerprint %q, want none", empty, got)
		}
	}
	var none *workspace.SecretFingerprints
	if none.Of("k", "f", []byte("v")) != "" || (&workspace.SecretFingerprints{FP: plainFingerprinter{}}).Of("k", "f", []byte("v")) != "" {
		t.Error("an unkeyed fingerprinter fingerprinted")
	}
}

func rotationService(lk *catalogLakekeeper, labels labelStore) *workspace.WarehouseService {
	svc := warehouseService(lk, labels)
	svc.Fingerprints = keyedFingerprints()
	return svc
}

// A rotation hands the new credential to the catalog and records its
// fingerprint, which moves the version; a refused one changes nothing.
func TestWarehouse_RotateCredential(t *testing.T) {
	ctx := context.Background()
	lk := &catalogLakekeeper{warehouses: []core.Warehouse{
		{ID: "id-default", Name: "default"},
		{ID: "id-ext", Name: "ext", Storage: &core.WarehouseStorage{Bucket: "b", CredentialDelegationMode: "vended"}},
	}}
	labels := labelStore{}
	svc := rotationService(lk, labels)

	if _, err := svc.UpdateWarehouse(ctx, "u", "id-ext", "", "", workspace.Precondition{},
		workspace.WithStorageCredential(core.S3Config{AccessKeyID: "AK"})); !errors.Is(err, workspace.ErrInvalidStorageCredential) {
		t.Fatalf("half a key pair: err = %v", err)
	}

	w, err := svc.UpdateWarehouse(ctx, "u", "id-ext", "", "ext", workspace.IfVersion(0),
		workspace.WithStorageCredential(core.S3Config{AccessKeyID: "AK", SecretAccessKey: "SK", Bucket: "ignored"}))
	if err != nil {
		t.Fatal(err)
	}
	if w.CredentialFingerprint == "" || w.Version == 0 || labels["id-ext"].CredentialFingerprint != w.CredentialFingerprint {
		t.Fatalf("rotated = %+v; label %+v", w, labels["id-ext"])
	}
	if len(lk.updatedCredentials) != 1 || lk.updatedCredentials[0].SecretAccessKey != "SK" || lk.updatedCredentials[0].CredentialDelegationMode != "vended" {
		t.Fatalf("catalog got %+v", lk.updatedCredentials)
	}
	got, err := svc.GetWarehouse(ctx, "u", "id-ext", "")
	if err != nil || got.CredentialFingerprint != w.CredentialFingerprint || got.Version != w.Version || got.IsDefault {
		t.Fatalf("read back = %+v, %v", got, err)
	}

	var conflict *workspace.ErrVersionConflict
	if _, err := svc.UpdateWarehouse(ctx, "u", "id-ext", "", "", workspace.IfVersion(0),
		workspace.WithStorageCredential(core.S3Config{AccessKeyID: "AK2", SecretAccessKey: "SK2"})); !errors.As(err, &conflict) {
		t.Fatalf("stale rotation: err = %v", err)
	}

	lk.updateCredentialErr = errors.New("catalog refused")
	before := labels["id-ext"]
	if _, err := svc.UpdateWarehouse(ctx, "u", "id-ext", "", "", workspace.IfVersion(w.Version),
		workspace.WithStorageCredential(core.S3Config{AccessKeyID: "AK3", SecretAccessKey: "SK3"})); err == nil {
		t.Fatal("a rotation the catalog refused succeeded")
	}
	if after := labels["id-ext"]; after.CredentialFingerprint != before.CredentialFingerprint {
		t.Errorf("refused rotation left fingerprint %q, want %q back", after.CredentialFingerprint, before.CredentialFingerprint)
	}

	def, err := svc.GetWarehouse(ctx, "u", "id-default", "")
	if err != nil || !def.IsDefault {
		t.Errorf("default = %+v, %v; want is_default", def, err)
	}
}

func TestWarehouse_Delete(t *testing.T) {
	ctx := context.Background()
	lk := &catalogLakekeeper{warehouses: []core.Warehouse{
		{ID: "id-default", Name: "default"},
		{ID: "id-ext", Name: "ext"},
	}}
	var namespaces []core.CatalogNamespace
	var assignments []core.WarehouseAssignment
	lk.listNamespacesFn = func(string) ([]core.CatalogNamespace, error) { return namespaces, nil }
	lk.getWarehouseAssignmentsFn = func(context.Context, string, string, string) ([]core.WarehouseAssignment, error) {
		return assignments, nil
	}
	labels := labelStore{"id-ext": {DisplayName: "External", Version: 7}}
	svc := rotationService(lk, labels)

	if err := svc.DeleteWarehouse(ctx, "u", "id-default", workspace.Precondition{}); !errors.Is(err, workspace.ErrWarehouseIsDefault) {
		t.Fatalf("default: err = %v", err)
	}
	namespaces = []core.CatalogNamespace{{Name: "raw"}}
	if err := svc.DeleteWarehouse(ctx, "u", "id-ext", workspace.Precondition{}); !errors.Is(err, workspace.ErrWarehouseNotEmpty) {
		t.Fatalf("with a namespace: err = %v", err)
	}
	namespaces = nil
	assignments = []core.WarehouseAssignment{
		{UserID: "oidc~admin/lk-acme-bi", Relation: "select"},
		{UserID: "oidc~admin/lk-acme-bi", Relation: "describe"},
		{UserID: "oidc~someone-else"},
	}
	var inUse *workspace.ErrInUse
	if err := svc.DeleteWarehouse(ctx, "u", "id-ext", workspace.Precondition{}); !errors.As(err, &inUse) ||
		!slices.Equal(inUse.Slugs(workspace.DependantLakekeeperUser), []string{"bi"}) {
		t.Fatalf("with a service account: err = %v", err)
	}
	assignments = nil
	var conflict *workspace.ErrVersionConflict
	if err := svc.DeleteWarehouse(ctx, "u", "id-ext", workspace.IfVersion(6)); !errors.As(err, &conflict) || conflict.Current != 7 {
		t.Fatalf("stale delete: err = %v", err)
	}
	if len(lk.deletedWarehouses) != 0 {
		t.Fatalf("a refused delete deleted %v", lk.deletedWarehouses)
	}
	if err := svc.DeleteWarehouse(ctx, "u", "id-ext", workspace.IfVersion(7)); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(lk.deletedWarehouses, []string{"id-ext"}) {
		t.Errorf("deleted %v", lk.deletedWarehouses)
	}
	if _, ok := labels["id-ext"]; ok {
		t.Error("the label outlived its warehouse")
	}
	if err := svc.DeleteWarehouse(ctx, "u", "id-gone", workspace.Precondition{}); err != nil {
		t.Errorf("a warehouse already gone: err = %v", err)
	}
}

// An R2 warehouse that vends credentials needs the Cloudflare account and
// token on a rotation.
func TestWarehouse_RotateR2NeedsToken(t *testing.T) {
	ctx := context.Background()
	lk := &catalogLakekeeper{warehouses: []core.Warehouse{{ID: "id-r2", Name: "r2", Storage: &core.WarehouseStorage{StorageProvider: "cloudflare-r2", CredentialDelegationMode: "vended"}}}}
	svc := rotationService(lk, labelStore{})
	if _, err := svc.UpdateWarehouse(ctx, "u", "id-r2", "", "", workspace.Precondition{},
		workspace.WithStorageCredential(core.S3Config{AccessKeyID: "AK", SecretAccessKey: "SK"})); !errors.Is(err, workspace.ErrInvalidR2Credential) {
		t.Fatalf("no token: err = %v", err)
	}
	if _, err := svc.UpdateWarehouse(ctx, "u", "id-r2", "", "", workspace.Precondition{},
		workspace.WithStorageCredential(core.S3Config{AccessKeyID: "AK", SecretAccessKey: "SK", CloudflareAccountID: "acct", CloudflareAPIToken: "tok"})); err != nil {
		t.Fatal(err)
	}
}

// An R2 warehouse whose temporary keys come from the signer beside the
// catalog takes the key pair alone on a rotation: no token is needed, one sent
// does not reach the catalog, and the endpoint stays with the credential.
func TestWarehouse_RotateR2WithSigner(t *testing.T) {
	ctx := context.Background()
	const signer = "http://127.0.0.1:8085/r2-sts"
	lk := &catalogLakekeeper{warehouses: []core.Warehouse{{ID: "id-r2", Name: "r2", Storage: &core.WarehouseStorage{
		StorageProvider: "cloudflare-r2", CredentialDelegationMode: "vended", STSEndpoint: signer,
	}}}}
	svc := rotationService(lk, labelStore{})
	for _, cred := range []core.S3Config{
		{AccessKeyID: "AK", SecretAccessKey: "SK"},
		{AccessKeyID: "AK", SecretAccessKey: "SK", CloudflareAccountID: "acct", CloudflareAPIToken: "tok"},
	} {
		if _, err := svc.UpdateWarehouse(ctx, "u", "id-r2", "", "", workspace.Precondition{}, workspace.WithStorageCredential(cred)); err != nil {
			t.Fatalf("token %q: %v", cred.CloudflareAPIToken, err)
		}
	}
	if len(lk.updatedCredentials) != 2 {
		t.Fatalf("catalog got %d credentials, want 2", len(lk.updatedCredentials))
	}
	for _, got := range lk.updatedCredentials[:2] {
		if got.STSEndpoint != signer || got.CloudflareAPIToken != "" || got.CloudflareAccountID != "" || got.AccessKeyID != "AK" {
			t.Errorf("catalog got %+v", got)
		}
	}
}

// Only an R2 warehouse is on the signer: another warehouse with an STS
// endpoint of its own keeps its credential as sent, role included.
func TestWarehouse_RotateOtherSTSEndpointUnchanged(t *testing.T) {
	ctx := context.Background()
	lk := &catalogLakekeeper{warehouses: []core.Warehouse{{ID: "id-aws", Name: "aws", Storage: &core.WarehouseStorage{
		StorageProvider: "aws", CredentialDelegationMode: "vended", STSEndpoint: "https://sts.example.com",
	}}}}
	svc := rotationService(lk, labelStore{})
	if _, err := svc.UpdateWarehouse(ctx, "u", "id-aws", "", "", workspace.Precondition{},
		workspace.WithStorageCredential(core.S3Config{AccessKeyID: "AK", SecretAccessKey: "SK", AssumeRoleARN: "arn:aws:iam::1:role/r"})); err != nil {
		t.Fatal(err)
	}
	if got := lk.updatedCredentials; len(got) != 1 || got[0].STSEndpoint != "" || got[0].AssumeRoleARN == "" {
		t.Errorf("catalog got %+v", got)
	}
}

// A delete the catalog refuses keeps the label.
func TestWarehouse_DeleteRefusedByCatalogKeepsLabel(t *testing.T) {
	ctx := context.Background()
	lk := &catalogLakekeeper{warehouses: []core.Warehouse{{ID: "id-default", Name: "default"}, {ID: "id-ext", Name: "ext"}}}
	lk.getWarehouseAssignmentsFn = func(context.Context, string, string, string) ([]core.WarehouseAssignment, error) { return nil, nil }
	lk.deleteWarehouseErr = errors.New("protected")
	labels := labelStore{"id-ext": {DisplayName: "External", Version: 7}}
	svc := rotationService(lk, labels)
	if err := svc.DeleteWarehouse(ctx, "u", "id-ext", workspace.IfVersion(7)); err == nil {
		t.Fatal("a delete the catalog refused succeeded")
	}
	if labels["id-ext"].DisplayName != "External" {
		t.Fatalf("label after a refused delete = %+v", labels["id-ext"])
	}
}
