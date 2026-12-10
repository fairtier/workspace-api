// Command r2_sts makes temporary keys for Cloudflare R2 (package r2sts). It runs
// next to the catalog, in the same pod, and listens on localhost only.
// "r2_sts check" succeeds once it does: a startup probe, because the kubelet
// cannot reach localhost itself.
// See docs/r2-temporary-keys.md.
package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/fairtier/workspace-api/r2sts"
)

func main() {
	logger := slog.Default()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	do := run
	if slices.Equal(os.Args[1:], []string{"check"}) {
		do = check
	}
	if err := do(ctx, os.Getenv, logger); err != nil {
		logger.Error("failed to run", "err", err)
		os.Exit(1)
	}
}

// address is not configurable except for its port: an answer is a key in plain
// text.
func address(getenv func(string) string) string {
	return "127.0.0.1:" + cmp.Or(getenv("R2_STS_PORT"), "8085")
}

func check(ctx context.Context, getenv func(string) string, _ *slog.Logger) error {
	conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", address(getenv))
	if err != nil {
		return fmt.Errorf("not serving: %w", err)
	}
	return conn.Close()
}

func run(ctx context.Context, getenv func(string) string, logger *slog.Logger) error {
	h, err := r2sts.New(r2sts.Config{
		Endpoint: getenv("R2_STS_S3_ENDPOINT"), Bucket: getenv("R2_STS_S3_BUCKET"),
		AccessKeyID: getenv("R2_STS_S3_ACCESS_KEY_ID"), SecretAccessKey: getenv("R2_STS_S3_SECRET_ACCESS_KEY"),
		KeyPrefixes: splitPrefixes(getenv("R2_STS_KEY_PREFIXES")),
	}, logger)
	if err != nil {
		return err
	}
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", address(getenv))
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	return serve(ctx, listener, h, logger)
}

func serve(ctx context.Context, listener net.Listener, h *r2sts.Handler, logger *slog.Logger) error {
	mux := http.NewServeMux()
	h.Mount(mux)
	srv := &http.Server{Handler: mux, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	logger.Info("serving temporary R2 keys", "addr", listener.Addr().String(), "path", r2sts.Path)
	if err := srv.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve: %w", err)
	}
	<-stopped
	return nil
}

// splitPrefixes reads a comma-separated list. "/" is the bucket's root.
func splitPrefixes(s string) []string {
	var out []string
	for p := range strings.SplitSeq(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
