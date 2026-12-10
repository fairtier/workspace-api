package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/r2sts"
)

func TestRun(t *testing.T) {
	// A port that is free now.
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(l.Addr().String())
	_ = l.Close()

	env := map[string]string{
		"R2_STS_S3_ENDPOINT": "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com", "R2_STS_S3_BUCKET": "b",
		"R2_STS_S3_ACCESS_KEY_ID": "i", "R2_STS_S3_SECRET_ACCESS_KEY": "s", "R2_STS_PORT": port,
	}
	getenv := func(k string) string { return env[k] }
	logger := slog.New(slog.DiscardHandler)
	if err := check(t.Context(), getenv, logger); err == nil {
		t.Error("the check passes before anything is served")
	}
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- run(ctx, getenv, logger) }()

	url := "http://127.0.0.1:" + port + r2sts.Path
	var status int
	for range 100 {
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodPost, url, http.NoBody)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if resp, err := http.DefaultClient.Do(req); err == nil {
			status = resp.StatusCode
			_ = resp.Body.Close()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if status != http.StatusForbidden {
		t.Errorf("an unsigned request got status %d, want 403", status)
	}
	if err := check(t.Context(), getenv, logger); err != nil {
		t.Errorf("the check fails while it serves: %v", err)
	}
	stop()
	if err := <-done; err != nil {
		t.Errorf("stopping returned %v", err)
	}
}

func TestRunRefusesHalfAConfig(t *testing.T) {
	if err := run(t.Context(), func(string) string { return "" }, slog.New(slog.DiscardHandler)); err == nil {
		t.Error("started without a configuration")
	}
}

func TestSplitPrefixes(t *testing.T) {
	if got := splitPrefixes(" /, a/b ,,c"); !slices.Equal(got, []string{"/", "a/b", "c"}) {
		t.Errorf("got %q", got)
	}
}
