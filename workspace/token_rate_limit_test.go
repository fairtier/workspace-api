package workspace

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"math"
	"strings"
	"testing"
	"time"
)

func testRateLimiter(t *testing.T, limits TokenRateLimits) (*TokenRateLimiter, *time.Time, *bytes.Buffer) {
	t.Helper()
	var logs bytes.Buffer
	l := NewTokenRateLimiter(limits, slog.New(slog.NewTextHandler(&logs, nil)))
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	l.now = func() time.Time { return now }
	return l, &now, &logs
}

func refusal(t *testing.T, err error) *RateLimitedError {
	t.Helper()
	var rl *RateLimitedError
	if !errors.As(err, &rl) {
		t.Fatalf("err = %v, want a *RateLimitedError", err)
	}
	return rl
}

func TestTokenRateLimiter_BucketRefillsAndSaysWhen(t *testing.T) {
	l, now, logs := testRateLimiter(t, TokenRateLimits{Budgets: map[RateClass]RateBudget{
		RateQuery: {PerMinute: 6, Burst: 2}, // one every 10s
	}})
	ctx := context.Background()
	c := RateCaller{Credential: "token:t1", Owner: "customer-acme/alice", Surface: RateSurfaceMCP}
	for i := range 2 {
		if err := l.Allow(ctx, c, RateQuery); err != nil {
			t.Fatalf("call %d within the burst: %v", i, err)
		}
	}
	rl := refusal(t, l.Allow(ctx, c, RateQuery))
	if rl.Class != RateQuery || rl.Scope != "credential" || rl.RetryAfterSeconds() != 10 {
		t.Errorf("refusal = %+v (retry %ds), want query/credential/10s", rl, rl.RetryAfterSeconds())
	}
	// A refusal costs nothing: 10s later exactly one more is taken.
	*now = now.Add(10 * time.Second)
	if err := l.Allow(ctx, c, RateQuery); err != nil {
		t.Fatalf("after refilling one: %v", err)
	}
	if rl := refusal(t, l.Allow(ctx, c, RateQuery)); rl.RetryAfterSeconds() != 10 {
		t.Errorf("retry after %ds, want 10", rl.RetryAfterSeconds())
	}
	// A long pause refills to the burst, no further.
	*now = now.Add(time.Hour)
	for i := range 2 {
		if err := l.Allow(ctx, c, RateQuery); err != nil {
			t.Fatalf("call %d after an hour: %v", i, err)
		}
	}
	_ = refusal(t, l.Allow(ctx, c, RateQuery))

	out := logs.String()
	// One line a minute per bucket: the refusal 10s after the first is
	// counted, not logged.
	if strings.Count(out, "access token rate limited") != 2 || !strings.Contains(out, "credential=token:t1") ||
		!strings.Contains(out, "class=query") || !strings.Contains(out, "surface=mcp") {
		t.Errorf("log lines:\n%s", out)
	}
}

func TestTokenRateLimiter_ClassesAndOwners(t *testing.T) {
	l, _, _ := testRateLimiter(t, TokenRateLimits{
		Budgets: map[RateClass]RateBudget{
			RateRead:  {PerMinute: 60, Burst: 2},
			RateWrite: {PerMinute: 60, Burst: 1},
		},
		OwnerFactor: 2,
	})
	ctx := context.Background()
	a := RateCaller{Credential: "token:a", Owner: "alice"}
	b := RateCaller{Credential: "token:b", Owner: "alice"}
	other := RateCaller{Credential: "token:c", Owner: "bob"}

	for _, c := range []RateCaller{a, a, b, b} {
		if err := l.Allow(ctx, c, RateRead); err != nil {
			t.Fatalf("%s read within the owner's cap (4): %v", c.Credential, err)
		}
	}
	// a's own bucket is dry; b's is too, and alice's cap of 4 is spent.
	if rl := refusal(t, l.Allow(ctx, a, RateRead)); rl.Scope != "credential" {
		t.Errorf("a: scope %q, want credential", rl.Scope)
	}
	third := RateCaller{Credential: "token:d", Owner: "alice"}
	if rl := refusal(t, l.Allow(ctx, third, RateRead)); rl.Scope != "owner" {
		t.Errorf("a third token of alice's: scope %q, want owner", rl.Scope)
	}
	// Other classes and other people are untouched.
	if err := l.Allow(ctx, a, RateWrite); err != nil {
		t.Errorf("a write after the reads ran out: %v", err)
	}
	if err := l.Allow(ctx, other, RateRead); err != nil {
		t.Errorf("bob's read: %v", err)
	}
	// A class without a budget is unlimited.
	for range 100 {
		if err := l.Allow(ctx, a, RateTrigger); err != nil {
			t.Fatalf("unbudgeted class: %v", err)
		}
	}
}

func TestTokenRateLimiter_NilAndAnonymousAllowEverything(t *testing.T) {
	var l *TokenRateLimiter
	if err := l.Allow(context.Background(), RateCaller{Credential: "token:a"}, RateQuery); err != nil {
		t.Errorf("nil limiter: %v", err)
	}
	l2, _, _ := testRateLimiter(t, TokenRateLimits{Budgets: map[RateClass]RateBudget{RateRead: {PerMinute: 1, Burst: 1}}})
	for range 3 {
		if err := l2.Allow(context.Background(), RateCaller{}, RateRead); err != nil {
			t.Errorf("no credential key: %v", err)
		}
	}
}

// Idle buckets are dropped once they have refilled, so the map holds the
// recently active callers only.
func TestTokenRateLimiter_SweepsIdleBuckets(t *testing.T) {
	l, now, _ := testRateLimiter(t, TokenRateLimits{Budgets: map[RateClass]RateBudget{RateRead: {PerMinute: 60, Burst: 5}}, OwnerFactor: 2})
	ctx := context.Background()
	for i := range 50 {
		_ = l.Allow(ctx, RateCaller{Credential: "token:" + string(rune('a'+i%26)) + string(rune('a'+i/26)), Owner: "alice"}, RateRead)
	}
	if n := len(l.buckets); n != 51 {
		t.Fatalf("%d buckets, want 50 credentials + 1 owner", n)
	}
	*now = now.Add(2 * time.Minute)
	_ = l.Allow(ctx, RateCaller{Credential: "token:new"}, RateRead)
	if n := len(l.buckets); n != 1 {
		t.Errorf("%d buckets after a quiet spell, want only the new caller's", n)
	}
}

func TestRateLimitedError_Text(t *testing.T) {
	e := &RateLimitedError{Class: RateTrigger, Scope: "owner", RetryAfter: 1500 * time.Millisecond}
	if got := e.Error(); got != "rate limited: too many trigger calls by this person's credentials together; retry in 2s" {
		t.Errorf("Error() = %q", got)
	}
	if (&RateLimitedError{RetryAfter: 0}).RetryAfterSeconds() != 1 {
		t.Error("a zero wait is not rounded up to 1s")
	}
}

func TestDefaultTokenRateLimits_EveryClass(t *testing.T) {
	d := DefaultTokenRateLimits()
	for _, c := range RateClasses {
		if b := d.Budgets[c]; b.PerMinute <= 0 || b.Burst < 1 {
			t.Errorf("default budget for %s = %+v: every class is limited by default", c, b)
		}
	}
	if d.OwnerFactor < 1 {
		t.Errorf("owner factor %v", d.OwnerFactor)
	}
}

// A refusal waits for the slower of the two dry buckets.
func TestTokenRateLimiter_RetryAfterIsTheLongerWait(t *testing.T) {
	l, now, _ := testRateLimiter(t, TokenRateLimits{Budgets: map[RateClass]RateBudget{
		RateWrite: {PerMinute: 6, Burst: 1}, // credential: one every 10s; owner (x1): the same
	}, OwnerFactor: 1})
	ctx := context.Background()
	a := RateCaller{Credential: "token:a", Owner: "alice"}
	b := RateCaller{Credential: "token:b", Owner: "alice"}
	if err := l.Allow(ctx, a, RateWrite); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(5 * time.Second)
	// b's bucket is full; alice's has 0.5, 5s from one.
	if rl := refusal(t, l.Allow(ctx, b, RateWrite)); rl.Scope != "owner" || rl.RetryAfterSeconds() != 5 {
		t.Errorf("b: %+v, want owner/5s", rl)
	}
	*now = now.Add(4 * time.Second)
	// a's bucket: 0.9 (1s); alice's: 0.9 (1s). Both dry; at most the longer.
	rl := refusal(t, l.Allow(ctx, a, RateWrite))
	if rl.RetryAfterSeconds() != 1 {
		t.Errorf("a: retry %ds, want 1", rl.RetryAfterSeconds())
	}
}

func TestNewTokenRateLimiter_OwnsItsBudgets(t *testing.T) {
	budgets := map[RateClass]RateBudget{RateRead: {PerMinute: 1, Burst: 1}}
	l := NewTokenRateLimiter(TokenRateLimits{Budgets: budgets, OwnerFactor: math.NaN()}, nil)
	budgets[RateRead] = RateBudget{}
	got := l.Limits()
	got.Budgets[RateRead] = RateBudget{}
	if l.Limits().Budgets[RateRead].PerMinute != 1 {
		t.Error("the limiter's budgets changed through a map it was given or gave out")
	}
	if l.Limits().OwnerFactor != 1 {
		t.Errorf("a NaN owner factor became %v, want 1", l.Limits().OwnerFactor)
	}
}
