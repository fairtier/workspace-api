// Package objstore is a minimal S3-compatible object client used by the
// file-drop feature to write into a customer's own bucket (managed R2 or
// BYOS) with the per-customer credentials Terraform resolved into
// ActualConfig.EffectiveS3, and by the machine status to list the machine's
// backups there.
//
// Deliberately tiny: a few operations (PutObject, DeleteObject, HeadObject,
// ListObjectsV2), path-style addressing, hand-rolled SigV4. PUT signs with UNSIGNED-PAYLOAD so the request body streams straight
// from the caller without buffering or double-reading — accepted by R2,
// MinIO, and AWS-over-HTTPS alike.
package objstore

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/telemetry"
	"github.com/fairtier/workspace-api/workspace"
)

// Client implements workspace.ObjectStore against any S3-compatible endpoint.
type Client struct {
	client *http.Client
	now    func() time.Time // seam for signing tests
}

// New creates a Client. The generous timeout bounds a full streamed upload,
// not a single round trip.
func New() *Client {
	return &Client{
		// Instrumented: an upload that stalls is the customer's whole
		// experience of the feature, and this span is the only place the
		// bucket round trip is visible.
		client: telemetry.InstrumentHTTPClient(&http.Client{Timeout: 15 * time.Minute}),
		now:    time.Now,
	}
}

// Put streams body (exactly size bytes) to key in cfg's bucket.
func (c *Client) Put(ctx context.Context, cfg core.S3Config, key string, size int64, body io.Reader) error {
	req, encodedPath, err := c.newRequest(ctx, cfg, http.MethodPut, key)
	if err != nil {
		return err
	}
	req.Body = io.NopCloser(body)
	req.ContentLength = size

	signRequest(req, encodedPath, "", cfg, unsignedPayload, c.now().UTC())
	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("s3 put %q: %w", key, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("s3 put %q: HTTP %d: %s", key, resp.StatusCode, string(msg))
	}
	return nil
}

// Delete removes key from cfg's bucket. A 404 is success: the goal (object
// gone) is already met.
func (c *Client) Delete(ctx context.Context, cfg core.S3Config, key string) error {
	req, encodedPath, err := c.newRequest(ctx, cfg, http.MethodDelete, key)
	if err != nil {
		return err
	}
	signRequest(req, encodedPath, "", cfg, emptyPayloadSHA256, c.now().UTC())
	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("s3 delete %q: %w", key, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("s3 delete %q: HTTP %d: %s", key, resp.StatusCode, string(msg))
	}
	return nil
}

// Head reports whether key exists in cfg's bucket. A 2xx means present, a 404
// means absent; any other status (or a transport error) is returned as an
// error so callers can distinguish "definitely gone" from "could not tell".
func (c *Client) Head(ctx context.Context, cfg core.S3Config, key string) (bool, error) {
	req, encodedPath, err := c.newRequest(ctx, cfg, http.MethodHead, key)
	if err != nil {
		return false, err
	}
	signRequest(req, encodedPath, "", cfg, emptyPayloadSHA256, c.now().UTC())
	resp, err := c.client.Do(req)
	if err != nil {
		return false, fmt.Errorf("s3 head %q: %w", key, err)
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return false, nil
	case resp.StatusCode < 300:
		return true, nil
	default:
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return false, fmt.Errorf("s3 head %q: HTTP %d: %s", key, resp.StatusCode, string(msg))
	}
}

// newRequest builds the unsigned path-style request for an object operation
// and returns the canonically-encoded path used for signing.
func (c *Client) newRequest(ctx context.Context, cfg core.S3Config, method, key string) (*http.Request, string, error) {
	if cfg.Endpoint == "" || cfg.Bucket == "" {
		return nil, "", fmt.Errorf("s3 config missing endpoint or bucket")
	}
	if cfg.AccessKeyID == "" || cfg.SecretAccessKey == "" {
		return nil, "", fmt.Errorf("s3 config missing credentials")
	}
	encodedPath := "/" + cfg.Bucket + "/" + awsURIEncode(key, false)
	url := strings.TrimSuffix(cfg.Endpoint, "/") + encodedPath
	req, err := http.NewRequestWithContext(ctx, method, url, nil)
	if err != nil {
		return nil, "", err
	}
	return req, encodedPath, nil
}

const (
	emptyPayloadSHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	unsignedPayload    = "UNSIGNED-PAYLOAD"
)

// signRequest adds AWS SigV4 headers. canonicalQuery is the request's query
// string in SigV4's canonical form (canonicalQueryString), empty for none.
// payloadHash is either the empty-body constant or UNSIGNED-PAYLOAD for
// streamed bodies. Region defaults to "auto" (R2's convention) when unset.
func signRequest(req *http.Request, encodedPath, canonicalQuery string, cfg core.S3Config, payloadHash string, now time.Time) {
	region := cfg.Region
	if region == "" {
		region = "auto"
	}
	const service = "s3"

	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")
	req.Header.Set("x-amz-date", amzDate)
	req.Header.Set("x-amz-content-sha256", payloadHash)

	host := req.Host
	if host == "" {
		host = req.URL.Host
	}
	canonicalHeaders := "host:" + host + "\n" +
		"x-amz-content-sha256:" + payloadHash + "\n" +
		"x-amz-date:" + amzDate + "\n"
	const signedHeaders = "host;x-amz-content-sha256;x-amz-date"

	canonicalRequest := strings.Join([]string{
		req.Method,
		encodedPath,
		canonicalQuery,
		canonicalHeaders,
		signedHeaders,
		payloadHash,
	}, "\n")

	scope := strings.Join([]string{dateStamp, region, service, "aws4_request"}, "/")
	stringToSign := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		amzDate,
		scope,
		hexSHA256(canonicalRequest),
	}, "\n")

	kDate := hmacSHA256([]byte("AWS4"+cfg.SecretAccessKey), dateStamp)
	kRegion := hmacSHA256(kDate, region)
	kService := hmacSHA256(kRegion, service)
	kSigning := hmacSHA256(kService, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))

	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		cfg.AccessKeyID, scope, signedHeaders, signature))
}

func hexSHA256(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}

// awsURIEncode implements the AWS SigV4 URI-encoding rules: every byte is
// percent-encoded except unreserved characters, and '/' stays literal when
// encodeSlash is false (object keys keep their path shape).
func awsURIEncode(s string, encodeSlash bool) string {
	var b strings.Builder
	for _, c := range []byte(s) {
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9',
			c == '-', c == '.', c == '_', c == '~':
			b.WriteByte(c)
		case c == '/' && !encodeSlash:
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

// canonicalQueryString renders params in SigV4's canonical form, which is
// also a valid query string: keys sorted, keys and values URI-encoded with
// "/" encoded too.
func canonicalQueryString(params map[string]string) string {
	keys := make([]string, 0, len(params))
	for k := range params {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = awsURIEncode(k, true) + "=" + awsURIEncode(params[k], true)
	}
	return strings.Join(parts, "&")
}

// listBucketResult is the part of a ListObjectsV2 answer the lister reads.
type listBucketResult struct {
	Contents []struct {
		Key          string `xml:"Key"`
		Size         int64  `xml:"Size"`
		LastModified string `xml:"LastModified"`
	} `xml:"Contents"`
	CommonPrefixes []struct {
		Prefix string `xml:"Prefix"`
	} `xml:"CommonPrefixes"`
	IsTruncated           bool   `xml:"IsTruncated"`
	NextContinuationToken string `xml:"NextContinuationToken"`
}

// maxListResponseBytes bounds one page's answer: 1000 keys of up to 1 KiB
// each plus their metadata stay well under it.
const maxListResponseBytes = 4 << 20

// ListObjects returns one page (up to 1000 keys) of the bucket's keys under
// prefix (ListObjectsV2), grouped at delimiter when it is not empty. token
// continues an earlier page. A refusal (HTTP 401 or 403) is
// workspace.ErrMachineNotPermitted.
func (c *Client) ListObjects(ctx context.Context, cfg core.S3Config, prefix, delimiter, token string) (workspace.ObjectListing, error) {
	if cfg.Endpoint == "" || cfg.Bucket == "" || cfg.AccessKeyID == "" || cfg.SecretAccessKey == "" {
		return workspace.ObjectListing{}, fmt.Errorf("s3 config missing endpoint, bucket or credentials")
	}
	query := listQuery(prefix, delimiter, token)
	encodedPath := "/" + cfg.Bucket
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(cfg.Endpoint, "/")+encodedPath+"?"+query, nil)
	if err != nil {
		return workspace.ObjectListing{}, err
	}
	signRequest(req, encodedPath, query, cfg, emptyPayloadSHA256, c.now().UTC())
	resp, err := c.client.Do(req)
	if err != nil {
		return workspace.ObjectListing{}, fmt.Errorf("s3 list %q: %w", prefix, err)
	}
	defer resp.Body.Close()
	if err := listStatus(resp, prefix); err != nil {
		return workspace.ObjectListing{}, err
	}
	return decodeListing(io.LimitReader(resp.Body, maxListResponseBytes))
}

// listQuery is a ListObjectsV2 query string, in canonical form.
func listQuery(prefix, delimiter, token string) string {
	params := map[string]string{"list-type": "2", "prefix": prefix}
	if delimiter != "" {
		params["delimiter"] = delimiter
	}
	if token != "" {
		params["continuation-token"] = token
	}
	return canonicalQueryString(params)
}

// listStatus maps a listing's HTTP status to its error: a refusal (401,
// 403) is workspace.ErrMachineNotPermitted.
func listStatus(resp *http.Response, prefix string) error {
	switch {
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		return fmt.Errorf("s3 list %q: HTTP %d: %w", prefix, resp.StatusCode, workspace.ErrMachineNotPermitted)
	case resp.StatusCode >= 300:
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("s3 list %q: HTTP %d: %s", prefix, resp.StatusCode, string(msg))
	}
	return nil
}

func decodeListing(r io.Reader) (workspace.ObjectListing, error) {
	var res listBucketResult
	if err := xml.NewDecoder(r).Decode(&res); err != nil {
		return workspace.ObjectListing{}, fmt.Errorf("s3 list: decode: %w", err)
	}
	out := workspace.ObjectListing{
		Objects:        make([]workspace.ObjectInfo, 0, len(res.Contents)),
		CommonPrefixes: make([]string, 0, len(res.CommonPrefixes)),
	}
	for _, o := range res.Contents {
		// An unparsable time is left zero: the backup's time is read from
		// its name, not from here.
		t, _ := time.Parse(time.RFC3339Nano, o.LastModified)
		out.Objects = append(out.Objects, workspace.ObjectInfo{Key: o.Key, Size: o.Size, LastModified: t})
	}
	for _, p := range res.CommonPrefixes {
		out.CommonPrefixes = append(out.CommonPrefixes, p.Prefix)
	}
	if res.IsTruncated {
		// A truncated page without a token cannot be continued; stopping
		// there is what the caller's limits do anyway.
		out.NextToken = res.NextContinuationToken
	}
	return out, nil
}
