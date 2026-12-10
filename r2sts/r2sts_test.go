package r2sts

import (
	"bytes"
	"context"
	"crypto/hmac"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sts"
	"github.com/aws/smithy-go"
	"github.com/aws/smithy-go/middleware"
)

const (
	testAccount = "0123456789abcdef0123456789abcdef"
	testHost    = testAccount + ".r2.cloudflarestorage.com"
	testID      = "test-access-key-id"
	testSecret  = "test-secret-access-key"
	testTable   = "wh/01a25e65-3887-7c93-8d79-e33bb503a833/01a25e65-38bb-7cb0-93e4-56fd3c6ede6d/"
)

const (
	readActions   = `"s3:GetObject","s3:GetObjectVersion"`
	writeActions  = readActions + `,"s3:PutObject","s3:AbortMultipartUpload","s3:ListMultipartUploadParts"`
	deleteActions = readActions + `,"s3:PutObject","s3:DeleteObject","s3:AbortMultipartUpload","s3:ListMultipartUploadParts"`
)

// policy012 is what Lakekeeper 0.12.4 sends, byte for byte
// (get_sts_policy_string in crates/lakekeeper/src/service/storage/s3.rs).
func policy012(bucket, key, actions string) string {
	return `{"Statement":[{"Action":[` + actions + `],"Effect":"Allow","Resource":["arn:aws:s3:::` + bucket + `/` + key + `","arn:aws:s3:::` + bucket + `/` + key + `*"],"Sid":"TableAccess"},` + bucketStatements(bucket, key) + `],"Version":"2012-10-17"}`
}

// policy015 is what Lakekeeper 0.15.1 sends.
func policy015(bucket, key, actions string) string {
	return `{"Statement":[{"Action":[` + actions + `],"Effect":"Allow","Resource":"arn:aws:s3:::` + bucket + `/` + key + `*","Sid":"TableAccess"},` + bucketStatements(bucket, key) + `],"Version":"2012-10-17"}`
}

func bucketStatements(bucket, key string) string {
	return `{"Action":"s3:ListBucket","Condition":{"StringLike":{"s3:prefix":"` + key + `*"}},"Effect":"Allow","Resource":"arn:aws:s3:::` + bucket + `","Sid":"ListBucketForFolder"},` +
		`{"Action":"s3:GetBucketLocation","Effect":"Allow","Resource":"arn:aws:s3:::` + bucket + `","Sid":"GetBucketLocation"}`
}

type fixture struct {
	*Handler
	server *httptest.Server
	logs   *bytes.Buffer
}

func newFixture(t *testing.T, prefixes ...string) *fixture {
	t.Helper()
	logs := &bytes.Buffer{}
	h, err := New(Config{
		Endpoint: "https://" + testHost, Bucket: "ft-acme",
		AccessKeyID: testID, SecretAccessKey: testSecret, KeyPrefixes: prefixes,
	}, slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	h.Mount(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &fixture{Handler: h, server: srv, logs: logs}
}

// assumeRole asks with the real AWS client, so the signature check is tested
// against somebody else's signing code.
func (f *fixture) assumeRole(id, secret, policy string, change ...func(*sts.AssumeRoleInput)) (*sts.AssumeRoleOutput, error) {
	client := sts.New(sts.Options{
		Region: "auto", BaseEndpoint: aws.String(f.server.URL + "/r2-sts"), RetryMaxAttempts: 1,
		Credentials: credentials.NewStaticCredentialsProvider(id, secret, ""),
	})
	in := &sts.AssumeRoleInput{RoleSessionName: aws.String("lakekeeper-sts"), DurationSeconds: aws.Int32(3600), Policy: aws.String(policy)}
	for _, c := range change {
		c(in)
	}
	// The client insists on a role; Lakekeeper sends none for an S3-compatible store.
	return client.AssumeRole(context.Background(), in, func(o *sts.Options) {
		o.APIOptions = append(o.APIOptions, func(stack *middleware.Stack) error {
			_, err := stack.Initialize.Remove("OperationInputValidation")
			return err
		})
	})
}

func decodeClaims(t *testing.T, sessionToken string) (claims, string) {
	t.Helper()
	raw, err := base64.StdEncoding.DecodeString(sessionToken)
	if err != nil {
		t.Fatal(err)
	}
	token, ok := strings.CutPrefix(string(raw), "jwt/")
	if !ok {
		t.Fatalf("session token does not start with jwt/")
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		t.Fatalf("not a JWT: %d parts", len(parts))
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || !hmac.Equal(signature, hmacSHA256([]byte(testSecret), parts[0]+"."+parts[1])) {
		t.Fatal("the JWT is not signed with the secret of the pair")
	}
	header, _ := base64.RawURLEncoding.DecodeString(parts[0])
	if string(header) != `{"alg":"HS256","typ":"JWT"}` {
		t.Fatalf("header = %s", header)
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var c claims
	if err := json.Unmarshal(payload, &c); err != nil {
		t.Fatal(err)
	}
	return c, token
}

func TestAssumeRole(t *testing.T) {
	list := []string{"GetBucketLocation", "ListObjectsV1", "ListObjectsV2"}
	read := append([]string{"GetObject", "HeadObject"}, list...)
	write := append([]string{"PutObject", "CreateMultipartUpload", "UploadPart", "CompleteMultipartUpload", "AbortMultipartUpload", "ListParts"}, read...)
	del := append([]string{"DeleteObject", "DeleteObjects"}, write...)
	for _, version := range []struct {
		name  string
		build func(bucket, key, actions string) string
	}{{"0.12.4", policy012}, {"0.15.1", policy015}} {
		for _, tt := range []struct {
			name, asked string
			want        []string
		}{
			{"read", readActions, read},
			{"write without delete", writeActions, write},
			{"write and delete", deleteActions, del},
		} {
			t.Run(version.name+"/"+tt.name, func(t *testing.T) {
				f := newFixture(t, "wh")
				out, err := f.assumeRole(testID, testSecret, version.build("ft-acme", testTable, tt.asked))
				if err != nil {
					t.Fatal(err)
				}
				c, token := decodeClaims(t, *out.Credentials.SessionToken)
				slices.Sort(tt.want)
				if !slices.Equal(c.Actions, tt.want) {
					t.Errorf("actions = %v, want %v", c.Actions, tt.want)
				}
				if c.Bucket != "ft-acme" || !slices.Equal(c.Paths.PrefixPaths, []string{testTable}) || len(c.Paths.ObjectPaths) != 0 {
					t.Errorf("bucket %q, paths %+v", c.Bucket, c.Paths)
				}
				if c.Subject != testAccount || c.Issuer != testID || c.Audience != testHost {
					t.Errorf("sub %q, iss %q, aud %q", c.Subject, c.Issuer, c.Audience)
				}
				if c.ExpiresAt-c.IssuedAt != 3600 || out.Credentials.Expiration.Unix() != c.ExpiresAt {
					t.Errorf("lifetime %d s, answer says %v", c.ExpiresAt-c.IssuedAt, out.Credentials.Expiration)
				}
				if *out.Credentials.AccessKeyId != testID || *out.Credentials.SecretAccessKey != hexSHA256([]byte(token)) {
					t.Error("the temporary pair is not the one R2 derives from the token")
				}
			})
		}
	}
}

func TestRefusesWithoutProof(t *testing.T) {
	f := newFixture(t)
	policy := policy012("ft-acme", testTable, readActions)
	for name, pair := range map[string][2]string{
		"wrong secret": {testID, "another-secret"},
		"wrong id":     {"another-id", testSecret},
	} {
		_, err := f.assumeRole(pair[0], pair[1], policy)
		wantCode(t, name, err, "SignatureDoesNotMatch")
	}

	// Signed requests that somebody changes or replays, and unsigned ones.
	for name, tt := range map[string]struct {
		signedAt time.Duration
		service  string
		change   func(*http.Request)
	}{
		"no Authorization":   {change: func(r *http.Request) { r.Header.Del("Authorization") }},
		"two Authorizations": {change: func(r *http.Request) { r.Header.Add("Authorization", r.Header.Get("Authorization")) }},
		"another body": {change: func(r *http.Request) {
			setBody(r, form(strings.ReplaceAll(policy, "wh/", "xx/"), "3600"))
		}},
		"unsigned payload": {change: func(r *http.Request) {
			r.Header.Set("X-Amz-Content-Sha256", "UNSIGNED-PAYLOAD")
			setBody(r, form(policy, "900"))
		}},
		"another host":       {change: func(r *http.Request) { r.Host = "elsewhere" }},
		"too old":            {signedAt: -6 * time.Minute},
		"from the future":    {signedAt: 6 * time.Minute},
		"for another system": {service: "s3"},
		"date not signed": {change: func(r *http.Request) {
			r.Header.Set("Authorization", strings.Replace(r.Header.Get("Authorization"), ";x-amz-date", "", 1))
		}},
		"host not signed": {change: func(r *http.Request) {
			r.Header.Set("Authorization", strings.Replace(r.Header.Get("Authorization"), "host;", "", 1))
		}},
		"empty signature": {change: func(r *http.Request) {
			a, _, _ := strings.Cut(r.Header.Get("Authorization"), "Signature=")
			r.Header.Set("Authorization", a+"Signature=")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			service := tt.service
			if service == "" {
				service = "sts"
			}
			r := f.signed(t, form(policy, "3600"), service, time.Now().Add(tt.signedAt))
			if tt.change != nil {
				tt.change(r)
			}
			status, body := do(t, r)
			if status != http.StatusForbidden || !strings.Contains(body, "SignatureDoesNotMatch") {
				t.Errorf("status %d: %s", status, body)
			}
			if strings.Contains(body, "SessionToken") {
				t.Error("the refusal carries a key")
			}
		})
	}

	t.Run("unchanged is served", func(t *testing.T) {
		if status, body := do(t, f.signed(t, form(policy, "3600"), "sts", time.Now())); status != http.StatusOK {
			t.Errorf("status %d: %s", status, body)
		}
	})
}

func TestRefusesPolicies(t *testing.T) {
	good := policy012("ft-acme", testTable, readActions)
	replace := func(from, to string) string {
		if !strings.Contains(good, from) {
			t.Fatalf("the policy does not contain %q", from)
		}
		return strings.Replace(good, from, to, 1)
	}
	at := func(key string) string { return policy012("ft-acme", key, readActions) }
	cases := map[string]string{
		"none":                     "",
		"not JSON":                 "{",
		"trailing data":            good + "{}",
		"empty object":             "{}",
		"null":                     "null",
		"another bucket":           policy012("ft-other", testTable, readActions),
		"longer bucket name":       policy012("ft-acme-2", testTable, readActions),
		"whole bucket":             at(""),
		"the warehouse itself":     at("wh/"),
		"another warehouse":        at("wh2/ns/t/"),
		"longer prefix name":       at("whx/t/"),
		"no slash at the end":      at("wh/ns/t"),
		"parent directory":         at("wh/../backups/"),
		"current directory":        at("wh/./t/"),
		"empty directory":          at("wh//t/"),
		"backups":                  at("backups/postgres/"),
		"uploads":                  at("uploads/p/"),
		"backups in the warehouse": at("wh/backups/x/"),
		"wildcard in the path":     at("wh/*/"),
		"one-letter wildcard":      at("wh/?/"),
		"variable in the path":     at("wh/${aws:username}/"),
		"broken escape":            at("wh/${*/"),
		"control character":        at(`wh/a\u0000b/`),
		"backslash":                at(`wh/a\\b/`),
		"unknown action":           policy012("ft-acme", testTable, readActions+`,"s3:PutObjectAcl"`),
		"all actions":              policy012("ft-acme", testTable, `"s3:*"`),
		"action in other case":     policy012("ft-acme", testTable, `"s3:getobject"`),
		"no actions":               policy012("ft-acme", testTable, ""),
		"deny":                     replace(`"Effect":"Allow"`, `"Effect":"Deny"`),
		"another version":          replace("2012-10-17", "2008-10-17"),
		"no listing condition":     replace(`"Condition":{"StringLike":{"s3:prefix":"`+testTable+`*"}},`, ""),
		"wider listing":            replace(`{"s3:prefix":"`+testTable+`*"}`, `{"s3:prefix":"*"}`),
		"extra condition":          replace(`"Sid":"TableAccess"`, `"Sid":"TableAccess","Condition":{"Bool":{"aws:SecureTransport":"true"}}`),
		"second location":          replace(`/`+testTable+`*"],`, `/`+testTable+`*","arn:aws:s3:::ft-acme/wh/other/*"],`),
		"another second location":  replace(`,"arn:aws:s3:::ft-acme/`+testTable+`*"]`, `,"arn:aws:s3:::ft-acme/*"]`),
		"NotResource":              replace(`"Resource":["`, `"NotResource":["`),
		"extra statement":          replace(`],"Version"`, `,{"Sid":"KmsAccess","Effect":"Allow","Action":["kms:Decrypt"],"Resource":"k"}],"Version"`),
		"missing statement":        `{"Statement":[{"Action":[` + readActions + `],"Effect":"Allow","Resource":["arn:aws:s3:::ft-acme/` + testTable + `","arn:aws:s3:::ft-acme/` + testTable + `*"],"Sid":"TableAccess"}],"Version":"2012-10-17"}`,
		"name in other case":       replace(`"Statement"`, `"statement"`),
		"0.15 without wildcard":    strings.Replace(policy015("ft-acme", testTable, readActions), `/`+testTable+`*"`, `/`+testTable+`"`, 1),
	}
	f := newFixture(t, "wh")
	for name, policy := range cases {
		t.Run(name, func(t *testing.T) {
			status, body := do(t, f.signed(t, form(policy, "3600"), "sts", time.Now()))
			if status != http.StatusForbidden || !strings.Contains(body, "AccessDenied") {
				t.Errorf("status %d: %s", status, body)
			}
		})
	}
}

func TestLocations(t *testing.T) {
	for name, tt := range map[string]struct {
		prefixes []string
		key      string
		want     string // "" is refused
	}{
		"root warehouse":                 {nil, "ns/t/", "ns/t/"},
		"root warehouse, backups":        {nil, "backups/x/", ""},
		"root warehouse, uploads":        {nil, "uploads/x/", ""},
		"root, dlt's table":              {nil, "shop/orders/", "shop/orders/"},
		"root, dlt's pipeline state":     {nil, "shop/_dlt_pipeline_state/", ""},
		"root, dlt's load history":       {nil, "shop/_dlt_loads/x/", ""},
		"root, name starts like it":      {nil, "backups2/x/", "backups2/x/"},
		"root, everything":               {nil, "", ""},
		"second prefix":                  {[]string{"wh", "/b/c/"}, "b/c/t/", "b/c/t/"},
		"overlapping, the inner prefix":  {[]string{"a", "a/b"}, "a/b/", ""},
		"overlapping, inner uploads":     {[]string{"a", "a/b"}, "a/b/uploads/x/", ""},
		"overlapping, inner backups":     {[]string{"a/b", "a"}, "a/b/backups/x/", ""},
		"overlapping, around the inner":  {[]string{"a", "a/b/c"}, "a/b/", ""},
		"overlapping, a table":           {[]string{"a", "a/b"}, "a/b/t/", "a/b/t/"},
		"overlapping, a similar name":    {[]string{"a", "a/b"}, "a/bc/", "a/bc/"},
		"root and another, the other":    {[]string{"/", "wh"}, "wh/", ""},
		"root and another, its uploads":  {[]string{"/", "wh"}, "wh/uploads/p/", ""},
		"root and another, a root table": {[]string{"/", "wh"}, "shop/orders/", "shop/orders/"},
		"two slashes at the end":         {nil, "shop/orders//", ""},
		"only part of the prefix":        {[]string{"b/c"}, "b/t/", ""},
		"literal characters, unescaped":  {[]string{"wh"}, "wh/a${*}b${?}${$}{x}/", "wh/a*b?${x}/"},
		"not ASCII":                      {[]string{"wh"}, "wh/žluťoučký/", "wh/žluťoučký/"},
		"quotes and spaces":              {[]string{"wh"}, `wh/a \"b\"/`, `wh/a "b"/`},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, tt.prefixes...)
			g, err := f.scope.parsePolicy(policy012("ft-acme", tt.key, readActions))
			if (err == nil) != (tt.want != "") || g.prefix != tt.want {
				t.Errorf("prefix %q, err %v, want %q", g.prefix, err, tt.want)
			}
		})
	}
}

func TestRefusesRequests(t *testing.T) {
	f := newFixture(t, "wh")
	policy := policy012("ft-acme", testTable, readActions)
	good := form(policy, "3600")
	for name, tt := range map[string]struct {
		body   string
		change func(*http.Request)
		want   string
	}{
		"too long":         {body: form(policy, "3601"), want: "DurationSeconds"},
		"too short":        {body: form(policy, "899"), want: "DurationSeconds"},
		"negative":         {body: form(policy, "-3600"), want: "DurationSeconds"},
		"overflow":         {body: form(policy, "9223372036854775807"), want: "DurationSeconds"},
		"no lifetime":      {body: form(policy, ""), want: "DurationSeconds"},
		"another action":   {body: strings.Replace(good, "AssumeRole", "GetSessionToken", 1)},
		"a role":           {body: good + "&RoleArn=arn"},
		"a managed policy": {body: good + "&PolicyArns.member.1.arn=x"},
		"two policies":     {body: good + "&Policy=x"},
		"too large":        {body: good + "&x=" + strings.Repeat("a", maxBody)},
		"GET":              {body: good, change: func(r *http.Request) { r.Method = http.MethodGet }},
		"a query string":   {body: good, change: func(r *http.Request) { r.URL.RawQuery = "Policy=x" }},
		"another path":     {body: good, change: func(r *http.Request) { r.URL.Path += "x" }},
		"JSON":             {body: good, change: func(r *http.Request) { r.Header.Set("Content-Type", "application/json") }},
		"a temporary key":  {body: good, change: func(r *http.Request) { r.Header.Set("X-Amz-Security-Token", "x") }},
	} {
		t.Run(name, func(t *testing.T) {
			r := f.signed(t, tt.body, "sts", time.Now())
			if tt.change != nil {
				tt.change(r)
			}
			status, body := do(t, r)
			if status != http.StatusBadRequest || !strings.Contains(body, tt.want) || strings.Contains(body, "SessionToken") {
				t.Errorf("status %d: %s", status, body)
			}
		})
	}
}

func TestLogsNothingSecret(t *testing.T) {
	f := newFixture(t, "wh")
	out, err := f.assumeRole(testID, testSecret, policy012("ft-acme", testTable, readActions))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.assumeRole(testID, testSecret, policy012("ft-acme", "backups/x/", readActions))
	_, _ = f.assumeRole(testID, "another-secret", policy012("ft-acme", testTable, readActions))
	r := f.signed(t, form("{", "1"), "sts", time.Now())
	signature := r.Header.Get("Authorization")
	do(t, r)

	logs := f.logs.String()
	if n := strings.Count(logs, "refused a request"); n != 3 {
		t.Errorf("%d refusals logged, want 3", n)
	}
	for _, secret := range []string{
		testID, testSecret, "another-secret", *out.Credentials.SecretAccessKey, *out.Credentials.SessionToken,
		signature, "Signature=", "eyJ", "ft-acme", "backups", testTable,
	} {
		if strings.Contains(logs, secret) {
			t.Errorf("the log contains %q", secret)
		}
	}
}

func TestNewRefusesHalfAConfig(t *testing.T) {
	good := Config{Endpoint: "https://" + testHost, Bucket: "b", AccessKeyID: "i", SecretAccessKey: "s"}
	for name, change := range map[string]func(*Config){
		"no endpoint":      func(c *Config) { c.Endpoint = "" },
		"not R2":           func(c *Config) { c.Endpoint = "https://s3.example.com" },
		"looks like R2":    func(c *Config) { c.Endpoint = "https://" + testHost + ".example.com" },
		"not encrypted":    func(c *Config) { c.Endpoint = "http://" + testHost },
		"no bucket":        func(c *Config) { c.Bucket = "" },
		"no access key id": func(c *Config) { c.AccessKeyID = "" },
		"no secret":        func(c *Config) { c.SecretAccessKey = "" },
	} {
		cfg := good
		change(&cfg)
		if _, err := New(cfg, slog.Default()); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	good.Endpoint = "https://" + testAccount + ".eu.r2.cloudflarestorage.com/"
	h, err := New(good, slog.Default())
	if err != nil || h.account != testAccount || h.audience != testAccount+".eu.r2.cloudflarestorage.com" {
		t.Errorf("EU endpoint: %+v, %v", h, err)
	}
}

func wantCode(t *testing.T, name string, err error, code string) {
	t.Helper()
	var api smithy.APIError
	if !errors.As(err, &api) || api.ErrorCode() != code {
		t.Errorf("%s: err = %v, want %s", name, err, code)
	}
}

func form(policy, seconds string) string {
	return url.Values{
		"Action": {"AssumeRole"}, "Version": {"2011-06-15"}, "RoleSessionName": {"lakekeeper-sts"},
		"DurationSeconds": {seconds}, "Policy": {policy},
	}.Encode()
}

func (f *fixture) signed(t *testing.T, body, service string, at time.Time) *http.Request {
	t.Helper()
	r, err := http.NewRequest(http.MethodPost, f.server.URL+Path, nil)
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	setBody(r, body)
	creds := aws.Credentials{AccessKeyID: testID, SecretAccessKey: testSecret}
	if err := v4.NewSigner().SignHTTP(context.Background(), creds, r, hexSHA256([]byte(body)), service, "auto", at); err != nil {
		t.Fatal(err)
	}
	return r
}

func setBody(r *http.Request, body string) {
	r.Body = io.NopCloser(strings.NewReader(body))
	r.ContentLength = int64(len(body))
}

func do(t *testing.T, r *http.Request) (int, string) {
	t.Helper()
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}
