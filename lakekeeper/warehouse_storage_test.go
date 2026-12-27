package lakekeeper

import (
	"testing"

	managementv1 "github.com/lakekeeper/go-lakekeeper/pkg/apis/management/v1"

	"github.com/fairtier/workspace-api/core"
)

// A warehouse's storage reads back in the shape CreateWarehouse took it in.
func TestWarehouseStorage(t *testing.T) {
	str := func(s string) *string { return &s }
	yes, no := true, false
	aws := managementv1.S3FlavorAws
	for name, tc := range map[string]struct {
		in   *managementv1.StorageProfileS3
		want *core.WarehouseStorage
	}{
		"aws, vended": {
			in:   &managementv1.StorageProfileS3{Bucket: "b", Region: "eu-central-1", Flavor: &aws, StsEnabled: true, AssumeRoleArn: str("arn:aws:iam::1:role/r"), KeyPrefix: str("ws")},
			want: &core.WarehouseStorage{Bucket: "b", Region: "eu-central-1", KeyPrefix: "ws", StorageProvider: "aws", CredentialDelegationMode: "vended", AssumeRoleARN: "arn:aws:iam::1:role/r"},
		},
		"r2, remote signing by default": {
			in:   &managementv1.StorageProfileS3{Bucket: "b", Region: "auto", Endpoint: str("https://acct.r2.cloudflarestorage.com"), PathStyleAccess: &yes},
			want: &core.WarehouseStorage{Bucket: "b", Region: "auto", Endpoint: "https://acct.r2.cloudflarestorage.com", PathStyleAccess: true, StorageProvider: "cloudflare-r2", CredentialDelegationMode: "remote-signing"},
		},
		"r2, vended through the signer": {
			in:   &managementv1.StorageProfileS3{Bucket: "b", Region: "auto", Endpoint: str("https://acct.r2.cloudflarestorage.com"), StsEnabled: true, StsEndpoint: str("http://127.0.0.1:8085/r2-sts")},
			want: &core.WarehouseStorage{Bucket: "b", Region: "auto", Endpoint: "https://acct.r2.cloudflarestorage.com", StorageProvider: "cloudflare-r2", CredentialDelegationMode: "vended", STSEndpoint: "http://127.0.0.1:8085/r2-sts"},
		},
		"s3-compat, no delegation": {
			in:   &managementv1.StorageProfileS3{Bucket: "b", Region: "local", Endpoint: str("https://s3.example.com"), RemoteSigningEnabled: &no},
			want: &core.WarehouseStorage{Bucket: "b", Region: "local", Endpoint: "https://s3.example.com", StorageProvider: "s3-compat", CredentialDelegationMode: "none"},
		},
	} {
		got := warehouseStorage(managementv1.StorageProfile{StorageProfileS3: tc.in})
		if got == nil || *got != *tc.want {
			t.Errorf("%s: got %+v, want %+v", name, got, tc.want)
		}
	}
	if warehouseStorage(managementv1.StorageProfile{}) != nil {
		t.Error("a non-S3 storage read as S3")
	}
}
