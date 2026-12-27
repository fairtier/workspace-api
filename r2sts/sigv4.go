package r2sts

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	sigV4Algorithm = "AWS4-HMAC-SHA256"
	amzDateLayout  = "20060102T150405Z"
	// maxClockSkew bounds how long a captured request can be replayed. AWS
	// allows the same five minutes.
	maxClockSkew = 5 * time.Minute
)

// errBadSignature is the one answer to every failed proof, so that a caller
// cannot learn which part of it was wrong.
var errBadSignature = errors.New("the request is not signed with the expected key pair")

var sigV4Credential = regexp.MustCompile(`^([^/\s]+)/([0-9]{8})/([a-z0-9-]+)/sts/aws4_request$`)

// authorization is a parsed SigV4 Authorization header.
type authorization struct {
	accessKeyID   string
	date, region  string
	signedHeaders []string
	signature     []byte
}

// verifySigV4 checks that whoever sent r holds the key pair. body is what was
// read from r: its hash is computed here, never taken from a header, so an
// "unsigned payload" cannot pass.
func verifySigV4(r *http.Request, body []byte, accessKeyID, secretAccessKey string, now time.Time) error {
	auth, ok := parseAuthorization(r.Header.Values("Authorization"))
	if !ok {
		return errBadSignature
	}
	amzDate := r.Header.Get("X-Amz-Date")
	signedAt, err := time.Parse(amzDateLayout, amzDate)
	if err != nil || signedAt.Format("20060102") != auth.date || now.Sub(signedAt).Abs() > maxClockSkew {
		return errBadSignature
	}
	headers, ok := canonicalHeaders(r, auth.signedHeaders)
	if !ok {
		return errBadSignature
	}

	canonical := strings.Join([]string{
		r.Method, r.URL.EscapedPath(), "", headers,
		strings.Join(auth.signedHeaders, ";"), hexSHA256(body),
	}, "\n")
	toSign := strings.Join([]string{
		sigV4Algorithm, amzDate,
		auth.date + "/" + auth.region + "/sts/aws4_request",
		hexSHA256([]byte(canonical)),
	}, "\n")

	key := hmacSHA256([]byte("AWS4"+secretAccessKey), auth.date)
	for _, part := range []string{auth.region, "sts", "aws4_request", toSign} {
		key = hmacSHA256(key, part)
	}
	sameKey := subtle.ConstantTimeCompare([]byte(auth.accessKeyID), []byte(accessKeyID)) == 1
	if !hmac.Equal(key, auth.signature) || !sameKey {
		return errBadSignature
	}
	return nil
}

func parseAuthorization(values []string) (authorization, bool) {
	var a authorization
	if len(values) != 1 {
		return a, false
	}
	rest, ok := strings.CutPrefix(values[0], sigV4Algorithm+" ")
	if !ok {
		return a, false
	}
	fields := map[string]string{}
	for part := range strings.SplitSeq(rest, ",") {
		name, value, _ := strings.Cut(strings.TrimSpace(part), "=")
		if _, dup := fields[name]; dup {
			return a, false
		}
		fields[name] = value
	}
	credential := sigV4Credential.FindStringSubmatch(fields["Credential"])
	signature, err := hex.DecodeString(fields["Signature"])
	if len(fields) != 3 || credential == nil || err != nil || len(signature) != sha256.Size {
		return a, false
	}
	a.accessKeyID, a.date, a.region = credential[1], credential[2], credential[3]
	a.signature = signature
	a.signedHeaders = strings.Split(fields["SignedHeaders"], ";")
	return a, validSignedHeaders(a.signedHeaders)
}

// validSignedHeaders wants the list in its canonical form, with the two headers
// that tie the signature to this service and this moment.
func validSignedHeaders(names []string) bool {
	return slices.IsSorted(names) &&
		len(slices.Compact(slices.Clone(names))) == len(names) &&
		slices.Contains(names, "host") && slices.Contains(names, "x-amz-date")
}

func canonicalHeaders(r *http.Request, names []string) (string, bool) {
	var b strings.Builder
	for _, name := range names {
		var values []string
		switch name {
		case "host":
			values = []string{r.Host}
		case "content-length":
			values = []string{strconv.FormatInt(r.ContentLength, 10)}
		default:
			values = slices.Clone(r.Header.Values(name))
		}
		if name != strings.ToLower(name) || len(values) == 0 {
			return "", false
		}
		for i, v := range values {
			values[i] = strings.Join(strings.Fields(v), " ")
		}
		b.WriteString(name + ":" + strings.Join(values, ",") + "\n")
	}
	return b.String(), true
}

func hexSHA256(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}
