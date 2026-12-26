package workspace

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/fairtier/workspace-api/core"
)

// A token's rate limits: how often an agent's or a machine's credential may
// call this API, per kind of call (docs/mcp.md § "Rate limits"). A person
// signed in to the Console is never limited here; every MCP tool call and
// every RPC a workspace:manage token makes is.
//
// Each credential has a token bucket per class, and the person behind it one
// more per class, shared by all their tokens and OAuth grants, so minting
// tokens does not multiply what a person may spend. A call takes one token
// from both buckets of its class, or from neither: a refusal costs nothing.
//
// The buckets live in this process's memory. A box runs one replica, so they
// are the workspace's limits; with N replicas each keeps its own, a caller
// may spend up to N times as much, and a restart refills every bucket.

// RateClass is a kind of call with a budget of its own.
type RateClass string

const (
	// RateRead is a cheap read: a list, a get, a status.
	RateRead RateClass = "read"
	// RateQuery is SQL on the query engine (run_query, ExecuteQuery).
	RateQuery RateClass = "query"
	// RateTrigger starts work on the machine: a pipeline, transformation,
	// workflow or snapshot run, a source test, a mirror push.
	RateTrigger RateClass = "trigger"
	// RateWrite changes a definition, a repository file or a setting.
	RateWrite RateClass = "write"
)

// RateClasses are every class, in the order the configuration lists them.
var RateClasses = []RateClass{RateRead, RateQuery, RateTrigger, RateWrite}

// RateBudget is a class's per-credential budget: PerMinute calls a minute
// on average, Burst at once after a quiet spell. A PerMinute of 0 leaves the
// class unlimited.
type RateBudget struct {
	PerMinute float64
	Burst     int
}

// TokenRateLimits configure a TokenRateLimiter.
type TokenRateLimits struct {
	// Budgets per class, per credential.
	Budgets map[RateClass]RateBudget
	// OwnerFactor scales each budget (rate and burst) into the cap on all
	// of one person's credentials together. Below 1 means 1.
	OwnerFactor float64
}

// DefaultTokenRateLimits are sized for the smallest machine (4 GB): ample for
// an agent working at the pace of its model, short of what would crowd out
// the Console. A query takes a share of the agents' DuckFlight engine, a
// trigger starts a pod.
func DefaultTokenRateLimits() TokenRateLimits {
	return TokenRateLimits{
		Budgets: map[RateClass]RateBudget{
			RateRead:    {PerMinute: 300, Burst: 60},
			RateQuery:   {PerMinute: 30, Burst: 10},
			RateTrigger: {PerMinute: 6, Burst: 5},
			RateWrite:   {PerMinute: 30, Burst: 10},
		},
		OwnerFactor: 2,
	}
}

// RateCaller is who a call spends: the credential, and the person behind it.
// Neither is a secret: a token's id, an OAuth grant's client and person, a
// person's subject (or a workspace-owned token's principal).
type RateCaller struct {
	// Credential keys the credential's buckets, e.g. "token:<id>".
	Credential string
	// Owner keys the person's buckets; empty skips them.
	Owner string
	// Surface is where the call came in ("mcp", "api"), for the metric
	// and the log line only.
	Surface string
}

// RateLimitedError is a refused call: which class, whose bucket ran dry, and
// when one more call will be taken.
type RateLimitedError struct {
	Class      RateClass
	Scope      string // "credential" or "owner"
	RetryAfter time.Duration
}

func (e *RateLimitedError) Error() string {
	who := "this credential"
	if e.Scope == "owner" {
		who = "this person's credentials together"
	}
	return fmt.Sprintf("rate limited: too many %s calls by %s; retry in %ds", e.Class, who, e.RetryAfterSeconds())
}

// RetryAfterSeconds is RetryAfter rounded up to whole seconds, at least 1,
// as a Retry-After header states it.
func (e *RateLimitedError) RetryAfterSeconds() int {
	return max(1, int(math.Ceil(e.RetryAfter.Seconds())))
}

// TokenRateLimiter keeps the buckets. The zero value is not usable; a nil
// *TokenRateLimiter limits nothing.
type TokenRateLimiter struct {
	limits TokenRateLimits
	logger *slog.Logger
	now    func() time.Time

	mu        sync.Mutex
	buckets   map[rateKey]*tokenBucket
	lastSweep time.Time
	// logged is when a refusal of each bucket was last logged: one line a
	// minute per bucket, so a flood is a counter, not a log of its own.
	logged map[rateKey]time.Time

	limited metric.Int64Counter
}

type rateKey struct {
	owner bool
	id    string
	class RateClass
}

type tokenBucket struct {
	tokens float64
	last   time.Time
}

// NewTokenRateLimiter returns a limiter with these limits. logger may be nil.
func NewTokenRateLimiter(limits TokenRateLimits, logger *slog.Logger) *TokenRateLimiter {
	limits.Budgets = maps.Clone(limits.Budgets)
	if !(limits.OwnerFactor >= 1) || math.IsInf(limits.OwnerFactor, 0) { // NaN too

		limits.OwnerFactor = 1
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	limited, _ := meter.Int64Counter("workspace.access_token.rate_limited",
		metric.WithDescription("Calls refused because a credential's or a person's rate limit ran out"),
		metric.WithUnit("{call}"))
	return &TokenRateLimiter{
		limits:  limits,
		logger:  logger,
		now:     time.Now,
		buckets: make(map[rateKey]*tokenBucket),
		logged:  make(map[rateKey]time.Time),
		limited: limited,
	}
}

// Limits are the limiter's configuration.
func (l *TokenRateLimiter) Limits() TokenRateLimits {
	out := l.limits
	out.Budgets = maps.Clone(out.Budgets)
	return out
}

// Allow takes one call of class from the caller's buckets, or returns a
// *RateLimitedError and takes nothing. A nil limiter, an unlimited class and
// a caller with no credential key are always allowed.
func (l *TokenRateLimiter) Allow(ctx context.Context, c RateCaller, class RateClass) error {
	if l == nil || c.Credential == "" {
		return nil
	}
	budget := l.limits.Budgets[class]
	if budget.PerMinute <= 0 {
		return nil
	}
	refused, logIt := l.take(c, class)
	if refused == nil {
		return nil
	}

	l.limited.Add(ctx, 1, metric.WithAttributes(
		attribute.String("workspace.rate.class", string(class)),
		attribute.String("workspace.rate.scope", refused.Scope),
		attribute.String("workspace.rate.surface", c.Surface),
	))
	if !logIt {
		return refused
	}
	// The credential's key names a token by its id, never its secret.
	l.logger.WarnContext(ctx, "access token rate limited",
		"class", class, "scope", refused.Scope, "surface", c.Surface,
		"credential", c.Credential, "retry_after_s", refused.RetryAfterSeconds())
	return refused
}

// take takes one call of class from c's buckets, or says why not and
// whether to log the refusal.
func (l *TokenRateLimiter) take(c RateCaller, class RateClass) (*RateLimitedError, bool) {
	cred, owner := l.rule(class, false), l.rule(class, true)

	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.sweep(now)
	cb := l.bucket(rateKey{id: c.Credential, class: class}, cred, now)
	var ob *tokenBucket
	if c.Owner != "" {
		ob = l.bucket(rateKey{owner: true, id: c.Owner, class: class}, owner, now)
	}
	// Refused, the wait is the longer of the two dry buckets', so a client
	// that honours it is not refused again by the other.
	var refused *RateLimitedError
	var logKey rateKey
	if cb.tokens < 1 {
		refused = &RateLimitedError{Class: class, Scope: "credential", RetryAfter: cred.wait(cb)}
		logKey = rateKey{id: c.Credential, class: class}
	}
	if ob != nil && ob.tokens < 1 {
		if w := owner.wait(ob); refused == nil || w > refused.RetryAfter {
			refused = &RateLimitedError{Class: class, Scope: "owner", RetryAfter: w}
			logKey = rateKey{owner: true, id: c.Owner, class: class}
		}
	}
	if refused == nil {
		cb.tokens--
		if ob != nil {
			ob.tokens--
		}
		return nil, false
	}
	logIt := now.Sub(l.logged[logKey]) >= rateLogEvery
	if logIt {
		l.logged[logKey] = now
	}
	return refused, logIt
}

type rateRule struct {
	perSec float64
	burst  float64
}

// rule is a class's bucket shape for one credential, or for an owner.
func (l *TokenRateLimiter) rule(class RateClass, owner bool) rateRule {
	budget := l.limits.Budgets[class]
	r := rateRule{perSec: budget.PerMinute / 60, burst: float64(max(1, budget.Burst))}
	if owner {
		r.perSec *= l.limits.OwnerFactor
		r.burst = math.Max(1, math.Floor(r.burst*l.limits.OwnerFactor))
	}
	return r
}

// wait is how long until b holds one token.
func (r rateRule) wait(b *tokenBucket) time.Duration {
	return time.Duration((1 - b.tokens) / r.perSec * float64(time.Second))
}

// bucket returns key's bucket refilled to now, creating a full one.
// l.mu is held.
func (l *TokenRateLimiter) bucket(key rateKey, r rateRule, now time.Time) *tokenBucket {
	b, ok := l.buckets[key]
	if !ok {
		b = &tokenBucket{tokens: r.burst, last: now}
		l.buckets[key] = b
		return b
	}
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens = math.Min(r.burst, b.tokens+elapsed*r.perSec)
	}
	b.last = now
	return b
}

// rateSweepEvery is how often idle buckets are dropped; rateLogEvery, how
// often a bucket's refusals are logged.
const (
	rateSweepEvery = time.Minute
	rateLogEvery   = time.Minute
)

// sweep drops the buckets that have refilled completely, which a new one
// would equal, so the map holds only the callers active lately. l.mu is
// held.
func (l *TokenRateLimiter) sweep(now time.Time) {
	if now.Sub(l.lastSweep) < rateSweepEvery {
		return
	}
	l.lastSweep = now
	for k, t := range l.logged {
		if now.Sub(t) >= rateLogEvery {
			delete(l.logged, k)
		}
	}
	for k, b := range l.buckets {
		r := l.rule(k.class, k.owner)
		if b.tokens+now.Sub(b.last).Seconds()*r.perSec >= r.burst {
			delete(l.buckets, k)
		}
	}
}

// Where a call came in, as RateCaller.Surface names it.
const (
	RateSurfaceMCP = "mcp"
	RateSurfaceAPI = "api"
)

// AccessTokenRateCaller is what a call with an access token spends: the
// token's buckets, and its principal's (the owner for a person's token, the
// token itself for a workspace-owned one), whichever surface it calls.
func AccessTokenRateCaller(t *AccessToken, surface string) RateCaller {
	return RateCaller{Credential: "token:" + t.ID, Owner: string(t.Principal()), Surface: surface}
}

// OAuthRateCaller is what a call with an OAuth grant spends: the grant
// (one client acting for one person) and the person's buckets, the ones
// their access tokens share.
func OAuthRateCaller(clientID string, user core.UserID, surface string) RateCaller {
	return RateCaller{Credential: "oauth:" + clientID + "|" + string(user), Owner: string(user), Surface: surface}
}
