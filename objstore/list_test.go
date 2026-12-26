package objstore

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// The signing of a request with a query string, against AWS's own worked
// example (S3 API reference, "Signature Calculations for the Authorization
// Header", example GET Bucket (List Objects)).
func TestSignRequestWithQuery_AWSExample(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://examplebucket.s3.amazonaws.com/?max-keys=2&prefix=J", nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg := core.S3Config{Region: "us-east-1", AccessKeyID: "AKIAIOSFODNN7EXAMPLE", SecretAccessKey: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"}
	query := canonicalQueryString(map[string]string{"prefix": "J", "max-keys": "2"})
	if query != "max-keys=2&prefix=J" {
		t.Fatalf("canonical query = %q", query)
	}
	signRequest(req, "/", query, cfg, emptyPayloadSHA256, time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC))
	want := "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, " +
		"SignedHeaders=host;x-amz-content-sha256;x-amz-date, " +
		"Signature=34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"
	if got := req.Header.Get("Authorization"); got != want {
		t.Errorf("authorization =\n%s\nwant\n%s", got, want)
	}
}

func TestCanonicalQueryEncodesEverythingButUnreserved(t *testing.T) {
	got := canonicalQueryString(map[string]string{"prefix": "backups/postgres/a b+c/", "list-type": "2", "continuation-token": "1/abc=="})
	want := "continuation-token=1%2Fabc%3D%3D&list-type=2&prefix=backups%2Fpostgres%2Fa%20b%2Bc%2F"
	if got != want {
		t.Errorf("query = %q, want %q", got, want)
	}
}

const listPage1 = `<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>ft-acme</Name><Prefix>backups/postgres/</Prefix><KeyCount>3</KeyCount><MaxKeys>1000</MaxKeys>
  <Delimiter>/</Delimiter><IsTruncated>true</IsTruncated>
  <Contents><Key>backups/postgres/stray.sql.gz</Key><LastModified>2026-12-26T04:02:11.000Z</LastModified><ETag>"x"</ETag><Size>1234</Size><StorageClass>STANDARD</StorageClass></Contents>
  <CommonPrefixes><Prefix>backups/postgres/gitea/</Prefix></CommonPrefixes>
  <CommonPrefixes><Prefix>backups/postgres/workspace_api/</Prefix></CommonPrefixes>
  <NextContinuationToken>tok/2==</NextContinuationToken>
</ListBucketResult>`

const listPage2 = `<ListBucketResult><IsTruncated>false</IsTruncated>
  <CommonPrefixes><Prefix>backups/postgres/zz/</Prefix></CommonPrefixes>
</ListBucketResult>`

func TestListObjects(t *testing.T) {
	var reqs []*http.Request
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqs = append(reqs, r.Clone(context.Background()))
		if r.URL.Query().Get("continuation-token") == "" {
			_, _ = w.Write([]byte(listPage1))
			return
		}
		_, _ = w.Write([]byte(listPage2))
	}))
	defer srv.Close()
	c := testClient(srv)
	cfg := testConfig(srv.URL)

	p, err := c.ListObjects(context.Background(), cfg, "backups/postgres/", "/", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Objects) != 1 || p.Objects[0].Key != "backups/postgres/stray.sql.gz" || p.Objects[0].Size != 1234 ||
		!p.Objects[0].LastModified.Equal(time.Date(2026, 12, 26, 4, 2, 11, 0, time.UTC)) {
		t.Errorf("objects = %+v", p.Objects)
	}
	if strings.Join(p.CommonPrefixes, ",") != "backups/postgres/gitea/,backups/postgres/workspace_api/" || p.NextToken != "tok/2==" {
		t.Errorf("page = %+v", p)
	}
	p, err = c.ListObjects(context.Background(), cfg, "backups/postgres/", "/", p.NextToken)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.CommonPrefixes) != 1 || p.NextToken != "" {
		t.Errorf("last page = %+v", p)
	}

	r := reqs[0]
	if r.Method != http.MethodGet || r.URL.Path != "/ft-acme" {
		t.Errorf("request = %s %s", r.Method, r.URL.Path)
	}
	// The query string sent is the one signed.
	if r.URL.RawQuery != "delimiter=%2F&list-type=2&prefix=backups%2Fpostgres%2F" {
		t.Errorf("query = %s", r.URL.RawQuery)
	}
	if q := reqs[1].URL.Query(); q.Get("continuation-token") != "tok/2==" {
		t.Errorf("second query = %v", q)
	}
	if !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=AKIATEST/20260712/auto/s3/aws4_request") {
		t.Errorf("authorization = %q", r.Header.Get("Authorization"))
	}
}

func TestListObjectsRefusedIsNotPermitted(t *testing.T) {
	for _, code := range []int{http.StatusForbidden, http.StatusUnauthorized} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(code)
		}))
		_, err := testClient(srv).ListObjects(context.Background(), testConfig(srv.URL), "backups/", "/", "")
		srv.Close()
		if !errors.Is(err, workspace.ErrMachineNotPermitted) {
			t.Errorf("HTTP %d: %v", code, err)
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	if _, err := testClient(srv).ListObjects(context.Background(), testConfig(srv.URL), "backups/", "/", ""); err == nil ||
		errors.Is(err, workspace.ErrMachineNotPermitted) {
		t.Errorf("HTTP 500: %v", err)
	}
	if _, err := testClient(srv).ListObjects(context.Background(), core.S3Config{Bucket: "b"}, "backups/", "/", ""); err == nil {
		t.Error("listed without an endpoint")
	}
}
