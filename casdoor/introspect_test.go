package casdoor

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestIntrospectorActive(t *testing.T) {
	var calls atomic.Int32
	active := map[string]bool{"good": true, "revoked": false}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		id, secret, ok := r.BasicAuth()
		if !ok || id != "mcp-cid" || secret != "s3cret" {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_client"}`))
			return
		}
		if err := r.ParseForm(); err != nil || r.PostForm.Get("token_type_hint") != "access_token" {
			t.Errorf("form = %v, %v", r.PostForm, err)
		}
		switch tok := r.PostForm.Get("token"); tok {
		case "weird":
			_, _ = w.Write([]byte(`{"status":"error","msg":"no"}`))
		default:
			if active[tok] {
				_, _ = w.Write([]byte(`{"active":true,"token_type":"access-token"}`))
			} else {
				_, _ = w.Write([]byte(`{"active":false}`))
			}
		}
	}))
	defer srv.Close()

	now := time.Unix(1_800_000_000, 0)
	in := &Introspector{URL: srv.URL, ClientID: "mcp-cid", ClientSecret: "s3cret", now: func() time.Time { return now }}
	ctx := context.Background()

	if ok, err := in.Active(ctx, "good"); err != nil || !ok {
		t.Fatalf("good: %v %v", ok, err)
	}
	if ok, err := in.Active(ctx, "good"); err != nil || !ok || calls.Load() != 1 {
		t.Errorf("good again: %v %v, calls %d (want the cached answer)", ok, err, calls.Load())
	}
	now = now.Add(DefaultIntrospectionCacheTTL)
	if ok, err := in.Active(ctx, "good"); err != nil || !ok || calls.Load() != 2 {
		t.Errorf("after TTL: %v %v, calls %d (want Casdoor asked again)", ok, err, calls.Load())
	}

	// Inactive answers are not cached: every call asks.
	for range 2 {
		if ok, err := in.Active(ctx, "revoked"); err != nil || ok {
			t.Errorf("revoked: %v %v", ok, err)
		}
	}
	if calls.Load() != 4 {
		t.Errorf("calls = %d, want 4", calls.Load())
	}

	// An answer without "active" is an error, never active.
	if ok, err := in.Active(ctx, "weird"); err == nil || ok {
		t.Errorf("weird: %v %v", ok, err)
	}
	// Wrong client credentials: an error, never active.
	bad := &Introspector{URL: srv.URL, ClientID: "mcp-cid", ClientSecret: "wrong"}
	if ok, err := bad.Active(ctx, "good"); err == nil || ok {
		t.Errorf("bad client: %v %v", ok, err)
	}
	// Unreachable: an error.
	down := &Introspector{URL: "http://127.0.0.1:1/introspect", ClientID: "x", ClientSecret: "y"}
	if ok, err := down.Active(ctx, "good"); err == nil || ok {
		t.Errorf("down: %v %v", ok, err)
	}
	// Negative TTL disables the cache.
	nocache := &Introspector{URL: srv.URL, ClientID: "mcp-cid", ClientSecret: "s3cret", TTL: -1}
	before := calls.Load()
	_, _ = nocache.Active(ctx, "good")
	_, _ = nocache.Active(ctx, "good")
	if calls.Load()-before != 2 {
		t.Errorf("uncached calls = %d, want 2", calls.Load()-before)
	}
}

func TestIntrospectorCacheIsBounded(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	in := &Introspector{now: func() time.Time { return now }}
	for i := range maxCachedTokens + 10 {
		var k [32]byte
		k[0], k[1] = byte(i), byte(i>>8)
		in.remember(k, now)
	}
	if len(in.cache) > maxCachedTokens {
		t.Errorf("cache size = %d, cap %d", len(in.cache), maxCachedTokens)
	}
}
