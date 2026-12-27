// Package r2sts answers AWS STS AssumeRole with temporary keys for Cloudflare
// R2, which has no STS of its own. An Iceberg catalog that can vend credentials
// through an STS endpoint, such as Lakekeeper, then needs nothing but an S3 key
// pair for the one bucket, and no Cloudflare API token.
//
// Only the holder of the key pair gets an answer: the request must be signed
// with it. The answer opens less than the pair does, so the endpoint gives
// nobody a right they did not have. See docs/r2-temporary-keys.md.
package r2sts

import (
	"encoding/xml"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Path is where the endpoint is served, with and without its trailing slash.
const Path = "/r2-sts/"

const (
	// The shortest lifetime is AWS's. The longest is deliberately far below R2's
	// week: a temporary key cannot be taken back on its own.
	minTTL = 15 * time.Minute
	maxTTL = time.Hour

	maxBody = 16 << 10
)

// r2Endpoint is an account's S3 address, with or without a jurisdiction.
var r2Endpoint = regexp.MustCompile(`^https://(([0-9a-f]{32})\.(?:[a-z-]+\.)?r2\.cloudflarestorage\.com)/?$`)

// Config names the bucket and the key pair that signs.
type Config struct {
	Endpoint        string
	Bucket          string
	AccessKeyID     string
	SecretAccessKey string
	// KeyPrefixes are the key prefixes of the warehouses in the bucket. None, or
	// an empty one, means the bucket's root.
	KeyPrefixes []string
}

// Handler serves AssumeRole.
type Handler struct {
	accessKeyID, secretAccessKey string
	account, audience            string
	scope                        scope
	logger                       *slog.Logger
	now                          func() time.Time // seam for tests
}

// New checks cfg completely: a half-configured signer must not start.
func New(cfg Config, logger *slog.Logger) (*Handler, error) {
	endpoint := r2Endpoint.FindStringSubmatch(cfg.Endpoint)
	if endpoint == nil {
		return nil, errors.New("temporary R2 keys need an endpoint of the form https://<account id>.r2.cloudflarestorage.com")
	}
	if cfg.Bucket == "" || cfg.AccessKeyID == "" || cfg.SecretAccessKey == "" {
		return nil, errors.New("temporary R2 keys need a bucket and an S3 key pair")
	}
	prefixes := []string{}
	for _, p := range cfg.KeyPrefixes {
		prefixes = append(prefixes, strings.Trim(p, "/"))
	}
	if len(prefixes) == 0 {
		prefixes = []string{""}
	}
	return &Handler{
		accessKeyID: cfg.AccessKeyID, secretAccessKey: cfg.SecretAccessKey,
		audience: endpoint[1], account: endpoint[2],
		scope:  scope{bucket: cfg.Bucket, prefixes: prefixes},
		logger: logger, now: time.Now,
	}, nil
}

// Mount serves h on mux, with and without the trailing slash.
func (h *Handler) Mount(mux *http.ServeMux) {
	mux.Handle(Path, h)
	mux.Handle(strings.TrimSuffix(Path, "/"), h)
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	key, err := h.assumeRole(w, r)
	if err != nil {
		// The reason only. The request holds a signature and a path, and neither
		// belongs in a log.
		h.logger.WarnContext(r.Context(), "refused a request for a temporary R2 key", "reason", err.Error())
		writeError(w, err)
		return
	}
	writeXML(w, http.StatusOK, newAssumeRoleResponse(key))
}

var (
	errBadRequest = errors.New("only a plain AssumeRole request with a session policy is served")
	errBadTTL     = errors.New("DurationSeconds must be between 900 and 3600")
	errInternal   = errors.New("the temporary key could not be made")
)

// assumeRole checks the proof before it looks at anything the caller asks for.
func (h *Handler) assumeRole(w http.ResponseWriter, r *http.Request) (temporaryKey, error) {
	if !plainPost(r) {
		return temporaryKey{}, errBadRequest
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		return temporaryKey{}, errBadRequest
	}
	now := h.now().UTC()
	if err := verifySigV4(r, body, h.accessKeyID, h.secretAccessKey, now); err != nil {
		return temporaryKey{}, err
	}
	policy, ttl, err := parseForm(body)
	if err != nil {
		return temporaryKey{}, err
	}
	g, err := h.scope.parsePolicy(policy)
	if err != nil {
		return temporaryKey{}, err
	}
	key, err := h.sign(g, ttl, now)
	if err != nil {
		return temporaryKey{}, errInternal
	}
	return key, nil
}

// plainPost refuses what AssumeRole never looks like: another path below Path, a
// query string, another content type, or a caller that itself holds only a
// temporary key.
func plainPost(r *http.Request) bool {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	return err == nil && mediaType == "application/x-www-form-urlencoded" &&
		r.Method == http.MethodPost &&
		strings.TrimSuffix(r.URL.EscapedPath(), "/")+"/" == Path &&
		r.URL.RawQuery == "" && !r.URL.ForceQuery &&
		len(r.Header.Values("X-Amz-Security-Token")) == 0
}

// knownParams are the ones AssumeRole is served with. Any other one, a role or
// another policy for example, would be a wish the answer silently ignores.
var knownParams = []string{"Action", "Version", "RoleSessionName", "DurationSeconds", "Policy"}

func parseForm(body []byte) (policy string, ttl time.Duration, err error) {
	form, err := url.ParseQuery(string(body))
	if err != nil {
		return "", 0, errBadRequest
	}
	for name, values := range form {
		if len(values) != 1 || !slices.Contains(knownParams, name) {
			return "", 0, errBadRequest
		}
	}
	if form.Get("Action") != "AssumeRole" || form.Get("Version") != "2011-06-15" {
		return "", 0, errBadRequest
	}
	seconds, err := strconv.Atoi(form.Get("DurationSeconds"))
	// Compared as a number first: a huge one would overflow a Duration. Refused
	// and not shortened, because the caller keeps the key for as long as it asked.
	if err != nil || seconds < int(minTTL/time.Second) || seconds > int(maxTTL/time.Second) {
		return "", 0, errBadTTL
	}
	return form.Get("Policy"), time.Duration(seconds) * time.Second, nil
}

const stsNamespace = "https://sts.amazonaws.com/doc/2011-06-15/"

type assumeRoleResponse struct {
	XMLName     xml.Name `xml:"AssumeRoleResponse"`
	Namespace   string   `xml:"xmlns,attr"`
	Credentials struct {
		AccessKeyID     string `xml:"AccessKeyId"`
		SecretAccessKey string
		SessionToken    string
		Expiration      string
	} `xml:"AssumeRoleResult>Credentials"`
}

func newAssumeRoleResponse(key temporaryKey) assumeRoleResponse {
	out := assumeRoleResponse{Namespace: stsNamespace}
	out.Credentials.AccessKeyID = key.accessKeyID
	out.Credentials.SecretAccessKey = key.secretAccessKey
	out.Credentials.SessionToken = key.sessionToken
	out.Credentials.Expiration = key.expires.Format(time.RFC3339)
	return out
}

type errorResponse struct {
	XMLName   xml.Name `xml:"ErrorResponse"`
	Namespace string   `xml:"xmlns,attr"`
	Type      string   `xml:"Error>Type"`
	Code      string   `xml:"Error>Code"`
	Message   string   `xml:"Error>Message"`
}

func writeError(w http.ResponseWriter, err error) {
	out := errorResponse{Namespace: stsNamespace, Type: "Sender", Code: "ValidationError", Message: err.Error()}
	status := http.StatusBadRequest
	switch {
	case errors.Is(err, errBadSignature):
		out.Code, status = "SignatureDoesNotMatch", http.StatusForbidden
	case errors.Is(err, errBadPolicy):
		out.Code, status = "AccessDenied", http.StatusForbidden
	case errors.Is(err, errInternal):
		out.Type, out.Code, status = "Receiver", "InternalFailure", http.StatusInternalServerError
	}
	writeXML(w, status, out)
}

func writeXML(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "text/xml")
	w.WriteHeader(status)
	_ = xml.NewEncoder(w).Encode(v)
}
