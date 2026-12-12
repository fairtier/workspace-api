package casdoor

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// DefaultIntrospectionCacheTTL is how long a token Casdoor called active is
// believed without asking again. It bounds how long a revoked token, or a
// person disabled in Casdoor, keeps working.
const DefaultIntrospectionCacheTTL = 30 * time.Second

// maxCachedTokens caps the cache. Only tokens that already verified locally
// (signature, issuer, audience) are ever introspected, so the cache holds
// real, live sessions; the cap is a backstop, not an expected limit.
const maxCachedTokens = 4096

// Introspector asks Casdoor whether an access token is still good (RFC 7662).
//
// Casdoor 4.29 answers active=false when the token was revoked or has
// expired, when its record is gone, and when the person it belongs to is
// forbidden (disabled) or deleted — what a JWT alone cannot say before it
// expires. Any client pair may call the endpoint; a client tagged "dcr"
// reaches nothing else, so that is the credential to give it.
type Introspector struct {
	// URL is the introspection endpoint, e.g.
	// http://casdoor:8000/api/login/oauth/introspect.
	URL          string
	ClientID     string
	ClientSecret string
	// TTL overrides DefaultIntrospectionCacheTTL; negative disables caching.
	TTL time.Duration
	// Client defaults to the package's traced client.
	Client *http.Client
	// now is a seam for tests.
	now func() time.Time

	mu    sync.Mutex
	cache map[[sha256.Size]byte]time.Time // token hash -> believed active until
}

// Active reports whether Casdoor considers token active. An error means
// Casdoor could not be asked or did not answer sensibly; callers must treat
// it as "unknown", never as active.
func (i *Introspector) Active(ctx context.Context, token string) (bool, error) {
	key := sha256.Sum256([]byte(token))
	now := i.clock()
	if i.cached(key, now) {
		return true, nil
	}

	active, err := i.ask(ctx, token)
	if err != nil {
		return false, err
	}
	if active {
		i.remember(key, now)
	}
	return active, nil
}

// ask makes one introspection request.
func (i *Introspector) ask(ctx context.Context, token string) (bool, error) {
	form := url.Values{"token": {token}, "token_type_hint": {"access_token"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, i.URL, strings.NewReader(form.Encode()))
	if err != nil {
		return false, fmt.Errorf("build introspection request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	req.SetBasicAuth(url.QueryEscape(i.ClientID), url.QueryEscape(i.ClientSecret))

	client := i.Client
	if client == nil {
		client = tracedClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, fmt.Errorf("introspection request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return false, fmt.Errorf("read introspection response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return false, fmt.Errorf("introspection returned HTTP %d: %s", resp.StatusCode, oneLine(body))
	}
	return parseIntrospection(body)
}

// parseIntrospection reads the active field. Casdoor answers some errors
// with 200 and an error body, so only an explicit "active" counts.
func parseIntrospection(body []byte) (bool, error) {
	var r struct {
		Active *bool `json:"active"`
	}
	if err := json.Unmarshal(body, &r); err != nil {
		return false, fmt.Errorf("decode introspection response: %w", err)
	}
	if r.Active == nil {
		return false, fmt.Errorf("introspection response has no active field: %s", oneLine(body))
	}
	return *r.Active, nil
}

func (i *Introspector) clock() time.Time {
	if i.now != nil {
		return i.now()
	}
	return time.Now()
}

func (i *Introspector) ttl() time.Duration {
	if i.TTL == 0 {
		return DefaultIntrospectionCacheTTL
	}
	return i.TTL
}

func (i *Introspector) cached(key [sha256.Size]byte, now time.Time) bool {
	if i.ttl() < 0 {
		return false
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	until, ok := i.cache[key]
	return ok && now.Before(until)
}

// remember caches an active answer. Negative answers are not cached: an
// inactive token stays inactive, and the next request is refused anyway.
func (i *Introspector) remember(key [sha256.Size]byte, now time.Time) {
	if i.ttl() < 0 {
		return
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.cache == nil {
		i.cache = map[[sha256.Size]byte]time.Time{}
	}
	if len(i.cache) >= maxCachedTokens {
		for k, until := range i.cache {
			if !now.Before(until) {
				delete(i.cache, k)
			}
		}
		if len(i.cache) >= maxCachedTokens {
			clear(i.cache)
		}
	}
	i.cache[key] = now.Add(i.ttl())
}

func oneLine(b []byte) string {
	s := strings.Join(strings.Fields(string(b)), " ")
	if len(s) > 200 {
		s = s[:200] + "…"
	}
	return s
}
