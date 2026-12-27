// Package webhook delivers the workspace's failure webhook
// (workspace.WebhookPoster): one JSON POST to an address a workspace
// administrator chose, from inside the workspace.
//
// Because the address is chosen by a person and the request is made by the
// server, the transport is the SSRF guard's second half. A save already
// refuses an address that is not plausibly public
// (workspace.ValidateAlertWebhookURL); here every connection is checked
// again against the address it actually dials, after name resolution, so a
// public name that resolves (or is re-pointed) to a private, loopback,
// link-local or shared address is refused. No proxy from the environment is
// used (the check would then see only the proxy), and no redirect is
// followed.
//
// Each attempt is bounded (AttemptTimeout), the whole delivery too (Total),
// and a failure is retried at most Retries times, only when the receiver may
// recover (no answer, HTTP 429 or 5xx): a receiver that is down costs one
// alert, never a pile of them.
package webhook

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"

	"github.com/fairtier/workspace-api/workspace"
)

// Defaults for a Poster's zero fields. The worker's run report waits for the
// alerts (the dlt-worker allows 30s for that call), so Total stays well
// inside it, beside the relay's own 10s.
const (
	DefaultAttemptTimeout = 4 * time.Second
	DefaultTotal          = 10 * time.Second
	DefaultRetries        = 1
	DefaultBackoff        = time.Second
)

// userAgent names the sender, generically.
const userAgent = "workspace-api-failure-webhook/1"

// maxAnswer is how much of a refusal's body an error quotes.
const maxAnswer = 200

// Poster implements workspace.WebhookPoster.
type Poster struct {
	AttemptTimeout time.Duration
	Total          time.Duration
	Retries        int
	Backoff        time.Duration
	// allowAddress decides whether a dialled address may be connected to;
	// nil is the public-only rule (allowedAddress). The package's tests
	// widen it to reach an httptest receiver on loopback.
	allowAddress func(net.IP) bool

	once   sync.Once
	client *http.Client
}

var _ workspace.WebhookPoster = (*Poster)(nil)

// New returns a Poster with the defaults.
func New() *Poster { return &Poster{} }

// errPrivateAddress is a dial refused by the guard.
var errPrivateAddress = errors.New("the address resolves to a private, loopback or link-local network address, or names a port of the machine's own services, which a webhook may not use")

func (p *Poster) attemptTimeout() time.Duration {
	if p.AttemptTimeout > 0 {
		return p.AttemptTimeout
	}
	return DefaultAttemptTimeout
}

func (p *Poster) total() time.Duration {
	if p.Total > 0 {
		return p.Total
	}
	return DefaultTotal
}

func (p *Poster) retries() int {
	if p.Retries > 0 {
		return p.Retries
	}
	return DefaultRetries
}

func (p *Poster) backoff() time.Duration {
	if p.Backoff > 0 {
		return p.Backoff
	}
	return DefaultBackoff
}

func (p *Poster) allowed(ip net.IP) bool {
	if p.allowAddress != nil {
		return p.allowAddress(ip)
	}
	return allowedAddress(ip)
}

// Ranges the save-time rule (workspace.IsInternalIP) lets through but a
// connection from the machine must not reach: "this network" (0.0.0.0/8,
// which Linux routes to the host itself) and the NAT64 prefix, which maps
// onto any IPv4 address, private ones included. The same exclusions the
// dlt worker's egress policy makes.
var refusedNets = []*net.IPNet{
	{IP: net.IPv4(0, 0, 0, 0), Mask: net.CIDRMask(8, 32)},
	{IP: net.ParseIP("64:ff9b::"), Mask: net.CIDRMask(96, 128)},
}

func allowedAddress(ip net.IP) bool {
	if workspace.IsInternalIP(ip) {
		return false
	}
	for _, n := range refusedNets {
		if n.Contains(ip) {
			return false
		}
	}
	return true
}

// refusedPort reports a port of the machine's own services (SSH, etcd, the
// kubelet and the other node agents), which a name resolving to the
// machine's own public address would otherwise reach from inside, past any
// outside firewall. The dlt worker's egress policy refuses the same ones.
func refusedPort(port string) bool {
	n, err := strconv.Atoi(port)
	if err != nil {
		return true
	}
	return n == 22 || (n >= 2379 && n <= 2380) || (n >= 10249 && n <= 10260)
}

// httpClient returns the guarded client, built on first use.
func (p *Poster) httpClient() *http.Client {
	p.once.Do(p.buildClient)
	return p.client
}

func (p *Poster) buildClient() {
	dialer := &net.Dialer{
		Timeout: p.attemptTimeout(),
		// Control runs for every address the dialer tries, after
		// resolution: the address checked is the one connected to.
		Control: func(_, address string, _ syscall.RawConn) error {
			host, port, err := net.SplitHostPort(address)
			if err != nil || refusedPort(port) {
				return errPrivateAddress
			}
			ip := net.ParseIP(host)
			if ip == nil || !p.allowed(ip) {
				return errPrivateAddress
			}
			return nil
		},
	}
	p.client = &http.Client{
		Transport: &http.Transport{
			Proxy:                 nil,
			DialContext:           dialer.DialContext,
			TLSHandshakeTimeout:   p.attemptTimeout(),
			ResponseHeaderTimeout: p.attemptTimeout(),
			MaxIdleConns:          2,
			IdleConnTimeout:       30 * time.Second,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// PostWebhook POSTs body to rawURL (workspace.WebhookPoster). Errors never
// contain rawURL.
func (p *Poster) PostWebhook(ctx context.Context, rawURL string, body []byte) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, p.total())
	defer cancel()

	var status int
	var err error
	for attempt := 0; ; attempt++ {
		var retry bool
		status, retry, err = p.attempt(ctx, rawURL, body)
		if err == nil || !retry || attempt >= p.retries() {
			return status, err
		}
		select {
		case <-ctx.Done():
			return status, err
		case <-time.After(p.backoff()):
		}
	}
}

// attempt makes one POST. retry reports a failure worth one more try.
func (p *Poster) attempt(ctx context.Context, rawURL string, body []byte) (status int, retry bool, err error) {
	actx, cancel := context.WithTimeout(ctx, p.attemptTimeout())
	defer cancel()
	req, err := http.NewRequestWithContext(actx, http.MethodPost, rawURL, bytes.NewReader(body))
	if err != nil {
		return 0, false, errors.New("the webhook address is not a valid URL")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", userAgent)

	resp, err := p.httpClient().Do(req)
	if err != nil {
		return 0, !errors.Is(err, errPrivateAddress), transportError(err, p.attemptTimeout())
	}
	defer resp.Body.Close()
	answer, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return resp.StatusCode, false, nil
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		return resp.StatusCode, false, fmt.Errorf("the receiver answered HTTP %d (a redirect, which a webhook does not follow: use the address it redirects to)", resp.StatusCode)
	default:
		retry := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
		msg := fmt.Sprintf("the receiver answered HTTP %d", resp.StatusCode)
		if a := quoteAnswer(answer); a != "" {
			msg += ": " + a
		}
		return resp.StatusCode, retry, errors.New(msg)
	}
}

// transportError says why no answer arrived, without the URL that
// *url.Error carries in its text.
func transportError(err error, timeout time.Duration) error {
	if errors.Is(err, errPrivateAddress) {
		return errPrivateAddress
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		if ue.Timeout() {
			return fmt.Errorf("the receiver did not answer within %s", timeout)
		}
		err = ue.Err
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("the receiver did not answer within %s", timeout)
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return errors.New("the webhook's host name could not be resolved")
	}
	return fmt.Errorf("the request failed: %s", scrubURL(err.Error()))
}

// scrubURL drops anything URL-shaped from an inner error's text: the url
// package's errors are unwrapped above, but a TLS or proxy error may still
// quote the request.
func scrubURL(s string) string {
	fields := strings.Fields(s)
	for i, f := range fields {
		if strings.Contains(f, "://") {
			fields[i] = "[address]"
		}
	}
	return strings.Join(fields, " ")
}

// quoteAnswer is the start of a receiver's answer, one printable line.
func quoteAnswer(b []byte) string {
	s := strings.Map(func(r rune) rune {
		if unicode.IsPrint(r) {
			return r
		}
		return ' '
	}, string(b))
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > maxAnswer {
		s = string(r[:maxAnswer-1]) + "…"
	}
	return scrubURL(s)
}
