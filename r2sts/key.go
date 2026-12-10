package r2sts

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"
)

// temporaryKey is an S3 key pair with a session token. Never log it.
type temporaryKey struct {
	accessKeyID     string
	secretAccessKey string
	sessionToken    string
	expires         time.Time
}

// claims is the payload of R2's session token. "actions" and not the coarser
// "scope", which cannot tell writing from deleting.
type claims struct {
	Bucket    string     `json:"bucket"`
	Actions   []string   `json:"actions"`
	Paths     claimPaths `json:"paths"`
	Subject   string     `json:"sub"`
	Issuer    string     `json:"iss"`
	Audience  string     `json:"aud"`
	IssuedAt  int64      `json:"iat"`
	ExpiresAt int64      `json:"exp"`
}

type claimPaths struct {
	PrefixPaths []string `json:"prefixPaths"`
	ObjectPaths []string `json:"objectPaths"`
}

// sign makes a temporary key without asking anybody, as described in
// https://developers.cloudflare.com/r2/api/s3/temporary-credentials/. R2 keeps
// the temporary key within the rights of the pair that signs it.
func (h *Handler) sign(g grant, ttl time.Duration, now time.Time) (temporaryKey, error) {
	now = now.Truncate(time.Second)
	expires := now.Add(ttl)
	payload, err := json.Marshal(claims{
		Bucket:    h.scope.bucket,
		Actions:   g.actions,
		Paths:     claimPaths{PrefixPaths: []string{g.prefix}, ObjectPaths: []string{}},
		Subject:   h.account,
		Issuer:    h.accessKeyID,
		Audience:  h.audience,
		IssuedAt:  now.Unix(),
		ExpiresAt: expires.Unix(),
	})
	if err != nil {
		return temporaryKey{}, fmt.Errorf("encode the claims: %w", err)
	}
	encode := base64.RawURLEncoding.EncodeToString
	token := encode([]byte(`{"alg":"HS256","typ":"JWT"}`)) + "." + encode(payload)
	token += "." + encode(hmacSHA256([]byte(h.secretAccessKey), token))
	return temporaryKey{
		accessKeyID:     h.accessKeyID,
		secretAccessKey: hexSHA256([]byte(token)),
		sessionToken:    base64.StdEncoding.EncodeToString([]byte("jwt/" + token)),
		expires:         expires,
	}, nil
}
