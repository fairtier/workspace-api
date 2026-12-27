package webhook

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// loopbackPoster may reach an httptest receiver, which listens on loopback;
// everything else about it is the production transport.
func loopbackPoster() *Poster {
	return &Poster{
		AttemptTimeout: 500 * time.Millisecond,
		Total:          3 * time.Second,
		Backoff:        10 * time.Millisecond,
		allowAddress:   func(ip net.IP) bool { return ip.IsLoopback() },
	}
}

type hits struct {
	n    atomic.Int64
	body atomic.Value
}

func receiver(t *testing.T, h *hits, handle func(n int64, w http.ResponseWriter)) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := h.n.Add(1)
		b, _ := io.ReadAll(r.Body)
		h.body.Store(r.Method + " " + r.Header.Get("Content-Type") + " " + string(b))
		handle(n, w)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestPostWebhook_Delivers(t *testing.T) {
	h := &hits{}
	srv := receiver(t, h, func(_ int64, w http.ResponseWriter) { w.WriteHeader(http.StatusNoContent) })
	status, err := loopbackPoster().PostWebhook(context.Background(), srv.URL+"/hook?token=x", []byte(`{"text":"hi"}`))
	if err != nil || status != http.StatusNoContent {
		t.Fatalf("PostWebhook() = %d, %v", status, err)
	}
	if got := h.body.Load(); got != `POST application/json {"text":"hi"}` {
		t.Errorf("receiver saw %q", got)
	}
}

func TestPostWebhook_RefusesLoopbackByDefault(t *testing.T) {
	h := &hits{}
	srv := receiver(t, h, func(_ int64, w http.ResponseWriter) { w.WriteHeader(http.StatusOK) })
	p := New()
	p.Backoff = 10 * time.Millisecond
	status, err := p.PostWebhook(context.Background(), srv.URL+"/secret-path", []byte(`{}`))
	if !errors.Is(err, errPrivateAddress) || status != 0 {
		t.Fatalf("PostWebhook(loopback) = %d, %v; want the private-address refusal", status, err)
	}
	if h.n.Load() != 0 {
		t.Errorf("the receiver on loopback was reached %d times", h.n.Load())
	}
	if strings.Contains(err.Error(), "secret-path") || strings.Contains(err.Error(), "127.0.0.1") {
		t.Errorf("error %q quotes the address", err)
	}
}

func TestPostWebhook_RefusesPrivateAddresses(t *testing.T) {
	p := New()
	for _, ip := range []string{"127.0.0.1", "10.0.0.1", "172.16.0.1", "192.168.0.1", "169.254.169.254", "100.64.0.1", "::1", "fd00::1", "fe80::1", "0.0.0.0", "::ffff:127.0.0.1"} {
		if p.allowed(net.ParseIP(ip)) {
			t.Errorf("%s is allowed", ip)
		}
	}
	for _, ip := range []string{"0.1.2.3", "64:ff9b::a00:1"} {
		if p.allowed(net.ParseIP(ip)) {
			t.Errorf("%s is allowed", ip)
		}
	}
	for _, port := range []string{"22", "2379", "2380", "10250", "10255", "x"} {
		if !refusedPort(port) {
			t.Errorf("port %s is allowed", port)
		}
	}
	for _, port := range []string{"443", "80", "8443"} {
		if refusedPort(port) {
			t.Errorf("port %s is refused", port)
		}
	}
	for _, ip := range []string{"1.1.1.1", "2606:4700:4700::1111"} {
		if !p.allowed(net.ParseIP(ip)) {
			t.Errorf("%s is refused", ip)
		}
	}
}

func TestPostWebhook_RetriesOnceOnServerError(t *testing.T) {
	h := &hits{}
	srv := receiver(t, h, func(n int64, w http.ResponseWriter) {
		if n == 1 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	status, err := loopbackPoster().PostWebhook(context.Background(), srv.URL, []byte(`{}`))
	if err != nil || status != http.StatusOK || h.n.Load() != 2 {
		t.Fatalf("PostWebhook() = %d, %v after %d attempts; want 200 on the second", status, err, h.n.Load())
	}
}

func TestPostWebhook_RetriesAreBounded(t *testing.T) {
	h := &hits{}
	srv := receiver(t, h, func(_ int64, w http.ResponseWriter) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "down for maintenance")
	})
	status, err := loopbackPoster().PostWebhook(context.Background(), srv.URL, []byte(`{}`))
	if err == nil || status != http.StatusServiceUnavailable {
		t.Fatalf("PostWebhook() = %d, %v", status, err)
	}
	if h.n.Load() != 1+DefaultRetries {
		t.Errorf("attempts = %d, want %d", h.n.Load(), 1+DefaultRetries)
	}
	if !strings.Contains(err.Error(), "HTTP 503: down for maintenance") {
		t.Errorf("error = %q", err)
	}
}

func TestPostWebhook_ClientErrorIsNotRetried(t *testing.T) {
	h := &hits{}
	srv := receiver(t, h, func(_ int64, w http.ResponseWriter) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, "no_service")
	})
	_, err := loopbackPoster().PostWebhook(context.Background(), srv.URL+"/services/T/B/secret", []byte(`{}`))
	if err == nil || h.n.Load() != 1 {
		t.Fatalf("err = %v after %d attempts; want one refused attempt", err, h.n.Load())
	}
	if err.Error() != "the receiver answered HTTP 404: no_service" {
		t.Errorf("error = %q", err)
	}
}

func TestPostWebhook_TimesOut(t *testing.T) {
	h := &hits{}
	release := make(chan struct{})
	srv := receiver(t, h, func(_ int64, w http.ResponseWriter) {
		select {
		case <-release:
		case <-time.After(5 * time.Second):
		}
		w.WriteHeader(http.StatusOK)
	})
	defer close(release)
	p := loopbackPoster()
	p.AttemptTimeout = 100 * time.Millisecond
	start := time.Now()
	_, err := p.PostWebhook(context.Background(), srv.URL+"/secret", []byte(`{}`))
	if err == nil || !strings.Contains(err.Error(), "did not answer within") || strings.Contains(err.Error(), "secret") {
		t.Fatalf("err = %v, want a timeout that does not quote the address", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("took %s; the attempts are not bounded", elapsed)
	}
	if h.n.Load() != 1+DefaultRetries {
		t.Errorf("attempts = %d, want %d (a timeout is retried once)", h.n.Load(), 1+DefaultRetries)
	}
}

func TestPostWebhook_DoesNotFollowRedirects(t *testing.T) {
	h := &hits{}
	srv := receiver(t, h, func(_ int64, w http.ResponseWriter) {
		w.Header().Set("Location", "http://169.254.169.254/")
		w.WriteHeader(http.StatusTemporaryRedirect)
	})
	status, err := loopbackPoster().PostWebhook(context.Background(), srv.URL, []byte(`{}`))
	if err == nil || status != http.StatusTemporaryRedirect || h.n.Load() != 1 {
		t.Fatalf("PostWebhook() = %d, %v after %d attempts", status, err, h.n.Load())
	}
}

func TestPostWebhook_UnresolvableHost(t *testing.T) {
	_, err := New().PostWebhook(context.Background(), "https://no-such-host.invalid/secret", []byte(`{}`))
	if err == nil || strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "no-such-host") {
		t.Fatalf("err = %v, want one that does not quote the address", err)
	}
}
