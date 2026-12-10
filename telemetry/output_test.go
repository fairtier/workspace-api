package telemetry

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// These tests pin the whole HTTP telemetry: names, units and every attribute.
// otelhttp changes its defaults between releases, and nothing else notices
// when a dashboard loses its series. A failure here after an upgrade is a
// decision to make, not a string to update.

func TestClientTelemetry(t *testing.T) {
	rec := recordTelemetry(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/fail" {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	client := InstrumentHTTPClient(srv.Client())
	for _, r := range []struct{ method, path, body string }{
		{"GET", "/ok?q=1", ""},
		{"POST", "/ok", "body"},
		{"GET", "/fail", ""},
		{"PROPFIND", "/ok", ""},
	} {
		req, err := http.NewRequestWithContext(t.Context(), r.method, srv.URL+r.path, strings.NewReader(r.body))
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	got := rec.lines(t)
	for i := range got {
		got[i] = strings.ReplaceAll(strings.ReplaceAll(got[i], srv.URL, "URL"), "server.port="+u.Port(), "server.port=PORT")
	}
	assertLines(t, got, `
metric http.client.request.body.size [By] error.type=503 http.request.method=GET http.response.status_code=503 network.protocol.name=http network.protocol.version=1.1 server.address=127.0.0.1 server.port=PORT url.scheme=http
metric http.client.request.body.size [By] http.request.method=GET http.response.status_code=200 network.protocol.name=http network.protocol.version=1.1 server.address=127.0.0.1 server.port=PORT url.scheme=http
metric http.client.request.body.size [By] http.request.method=POST http.response.status_code=200 network.protocol.name=http network.protocol.version=1.1 server.address=127.0.0.1 server.port=PORT url.scheme=http
metric http.client.request.body.size [By] http.request.method=_OTHER http.response.status_code=200 network.protocol.name=http network.protocol.version=1.1 server.address=127.0.0.1 server.port=PORT url.scheme=http
metric http.client.request.duration [s] error.type=503 http.request.method=GET http.response.status_code=503 network.protocol.name=http network.protocol.version=1.1 server.address=127.0.0.1 server.port=PORT url.scheme=http
metric http.client.request.duration [s] http.request.method=GET http.response.status_code=200 network.protocol.name=http network.protocol.version=1.1 server.address=127.0.0.1 server.port=PORT url.scheme=http
metric http.client.request.duration [s] http.request.method=POST http.response.status_code=200 network.protocol.name=http network.protocol.version=1.1 server.address=127.0.0.1 server.port=PORT url.scheme=http
metric http.client.request.duration [s] http.request.method=_OTHER http.response.status_code=200 network.protocol.name=http network.protocol.version=1.1 server.address=127.0.0.1 server.port=PORT url.scheme=http
span client "HTTP GET" Error error.type=503 http.request.method=GET http.response.status_code=503 network.protocol.version=1.1 server.address=127.0.0.1 server.port=PORT url.full=URL/fail
span client "HTTP GET" Unset http.request.method=GET http.response.status_code=200 network.protocol.version=1.1 server.address=127.0.0.1 server.port=PORT url.full=URL/ok?q=1
span client "HTTP POST" Unset http.request.method=POST http.response.status_code=200 network.protocol.version=1.1 server.address=127.0.0.1 server.port=PORT url.full=URL/ok
span client "HTTP PROPFIND" Unset http.request.method=_OTHER http.request.method_original=PROPFIND http.response.status_code=200 network.protocol.version=1.1 server.address=127.0.0.1 server.port=PORT url.full=URL/ok`)
}

func TestServerTelemetry(t *testing.T) {
	rec := recordTelemetry(t)
	var gotQuery string
	mux := http.NewServeMux()
	mux.HandleFunc("/ok", func(w http.ResponseWriter, r *http.Request) {
		gotQuery += r.URL.RawQuery
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = io.WriteString(w, "hello")
	})
	mux.HandleFunc("/fail", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) })
	mux.HandleFunc("/healthz", func(http.ResponseWriter, *http.Request) {})

	h := InstrumentHandler(mux, "test", otelhttp.WithFilter(func(r *http.Request) bool { return r.URL.Path != "/healthz" }))
	for _, r := range []*http.Request{
		httptest.NewRequest("GET", "http://ws.example.com:8443/ok?code=secret", nil),
		httptest.NewRequest("POST", "http://ws.example.com/ok", strings.NewReader("body")),
		httptest.NewRequest("GET", "http://ws.example.com/fail", nil),
		httptest.NewRequest("GET", "http://ws.example.com/missing", nil),
		httptest.NewRequest("GET", "http://ws.example.com/healthz", nil),
	} {
		h.ServeHTTP(httptest.NewRecorder(), r)
	}

	if gotQuery != "code=secret" {
		t.Errorf("the handler saw query %q, want it unchanged", gotQuery)
	}
	assertLines(t, rec.lines(t), `
metric http.server.request.body.size [By] http.request.method=GET http.response.status_code=200 http.route=/ok network.protocol.name=http network.protocol.version=1.1 server.address=ws.example.com server.port=8443 url.scheme=http
metric http.server.request.body.size [By] http.request.method=GET http.response.status_code=404 network.protocol.name=http network.protocol.version=1.1 server.address=ws.example.com url.scheme=http
metric http.server.request.body.size [By] http.request.method=GET http.response.status_code=500 http.route=/fail network.protocol.name=http network.protocol.version=1.1 server.address=ws.example.com url.scheme=http
metric http.server.request.body.size [By] http.request.method=POST http.response.status_code=200 http.route=/ok network.protocol.name=http network.protocol.version=1.1 server.address=ws.example.com url.scheme=http
metric http.server.request.duration [s] http.request.method=GET http.response.status_code=200 http.route=/ok network.protocol.name=http network.protocol.version=1.1 server.address=ws.example.com server.port=8443 url.scheme=http
metric http.server.request.duration [s] http.request.method=GET http.response.status_code=404 network.protocol.name=http network.protocol.version=1.1 server.address=ws.example.com url.scheme=http
metric http.server.request.duration [s] http.request.method=GET http.response.status_code=500 http.route=/fail network.protocol.name=http network.protocol.version=1.1 server.address=ws.example.com url.scheme=http
metric http.server.request.duration [s] http.request.method=POST http.response.status_code=200 http.route=/ok network.protocol.name=http network.protocol.version=1.1 server.address=ws.example.com url.scheme=http
metric http.server.response.body.size [By] http.request.method=GET http.response.status_code=200 http.route=/ok network.protocol.name=http network.protocol.version=1.1 server.address=ws.example.com server.port=8443 url.scheme=http
metric http.server.response.body.size [By] http.request.method=GET http.response.status_code=404 network.protocol.name=http network.protocol.version=1.1 server.address=ws.example.com url.scheme=http
metric http.server.response.body.size [By] http.request.method=GET http.response.status_code=500 http.route=/fail network.protocol.name=http network.protocol.version=1.1 server.address=ws.example.com url.scheme=http
metric http.server.response.body.size [By] http.request.method=POST http.response.status_code=200 http.route=/ok network.protocol.name=http network.protocol.version=1.1 server.address=ws.example.com url.scheme=http
span server "GET /fail" Error client.address=192.0.2.1 http.request.method=GET http.response.status_code=500 network.peer.address=192.0.2.1 network.peer.port=1234 network.protocol.version=1.1 server.address=ws.example.com url.path=/fail url.scheme=http
span server "GET /missing" Unset client.address=192.0.2.1 http.request.method=GET http.response.body.size=19 http.response.status_code=404 network.peer.address=192.0.2.1 network.peer.port=1234 network.protocol.version=1.1 server.address=ws.example.com url.path=/missing url.scheme=http
span server "GET /ok" Unset client.address=192.0.2.1 http.request.method=GET http.response.body.size=5 http.response.status_code=200 network.peer.address=192.0.2.1 network.peer.port=1234 network.protocol.version=1.1 server.address=ws.example.com server.port=8443 url.path=/ok url.scheme=http
span server "POST /ok" Unset client.address=192.0.2.1 http.request.body.size=4 http.request.method=POST http.response.body.size=5 http.response.status_code=200 network.peer.address=192.0.2.1 network.peer.port=1234 network.protocol.version=1.1 server.address=ws.example.com url.path=/ok url.scheme=http`)
}

func TestServerAddress(t *testing.T) {
	t.Parallel()
	for host, want := range map[string]string{
		"ws.example.com":      "ws.example.com",
		"ws.example.com:80":   "ws.example.com",
		"ws.example.com:8080": "ws.example.com:8080",
		"[::1]":               "::1",
		"[::1]:8080":          "::1:8080",
	} {
		var got []string
		for _, a := range serverAddress(&http.Request{Host: host}) {
			got = append(got, a.Value.String())
		}
		if s := strings.Join(got, ":"); s != want {
			t.Errorf("serverAddress(%q) = %q, want %q", host, s, want)
		}
	}
}

func assertLines(t *testing.T, got []string, want string) {
	t.Helper()
	wantLines := strings.Split(strings.TrimSpace(want), "\n")
	for _, l := range got {
		if !slices.Contains(wantLines, l) {
			t.Errorf("unexpected: %s", l)
		}
	}
	for _, l := range wantLines {
		if !slices.Contains(got, l) {
			t.Errorf("missing:    %s", l)
		}
	}
}

// recorder holds what was emitted since recordTelemetry.
type recorder struct {
	spans  *tracetest.InMemoryExporter
	reader *sdkmetric.ManualReader
}

// recordTelemetry replaces the global providers until the test ends. Tests that use it
// cannot run in parallel.
func recordTelemetry(t *testing.T) *recorder {
	t.Helper()
	r := &recorder{spans: tracetest.NewInMemoryExporter(), reader: sdkmetric.NewManualReader()}
	prevT, prevM := otel.GetTracerProvider(), otel.GetMeterProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(r.spans)))
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(r.reader)))
	t.Cleanup(func() {
		otel.SetTracerProvider(prevT)
		otel.SetMeterProvider(prevM)
	})
	return r
}

// lines renders every span and every metric series, sorted.
func (r *recorder) lines(t *testing.T) []string {
	t.Helper()
	render := func(attrs []attribute.KeyValue) string {
		var kvs []string
		for _, a := range attrs {
			kvs = append(kvs, string(a.Key)+"="+a.Value.String())
		}
		slices.Sort(kvs)
		return strings.Join(kvs, " ")
	}

	var out []string
	for _, s := range r.spans.GetSpans() {
		out = append(out, fmt.Sprintf("span %s %q %s %s", s.SpanKind, s.Name, s.Status.Code, render(s.Attributes)))
	}

	var rm metricdata.ResourceMetrics
	if err := r.reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			for _, set := range attributeSets(t, m.Data) {
				out = append(out, fmt.Sprintf("metric %s [%s] %s", m.Name, m.Unit, render(set.ToSlice())))
			}
		}
	}
	slices.Sort(out)
	return out
}

func attributeSets(t *testing.T, data metricdata.Aggregation) []attribute.Set {
	t.Helper()
	var sets []attribute.Set
	switch d := data.(type) {
	case metricdata.Histogram[float64]:
		for _, p := range d.DataPoints {
			sets = append(sets, p.Attributes)
		}
	case metricdata.Histogram[int64]:
		for _, p := range d.DataPoints {
			sets = append(sets, p.Attributes)
		}
	case metricdata.Sum[int64]:
		for _, p := range d.DataPoints {
			sets = append(sets, p.Attributes)
		}
	default:
		t.Fatalf("unhandled metric type %T", data)
	}
	return sets
}
