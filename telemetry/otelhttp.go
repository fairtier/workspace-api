package telemetry

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"sync"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// otelhttp 0.73 changed what it reports by default. Dashboards, alerts and
// saved trace searches depend on the names and attributes, so this file holds
// them where they were. output_test.go pins the result.
//
// One change is kept on purpose: server metrics no longer carry server.address
// and server.port. They come from the Host header, so any client could create
// new series at will. Spans still have them.

// otelTransportType is how a transport that is already instrumented is
// recognised: otelhttp 0.73 no longer exports the type.
var otelTransportType = reflect.TypeOf(otelhttp.NewTransport(nil))

// keepOptInTelemetry turns on what otelhttp 0.73 made opt-in: the body-size
// histograms and url.scheme on client metrics. Environment variables are the
// only switch it has, and it reads them when a transport or handler is built.
// A variable that is already set is left alone.
var keepOptInTelemetry = sync.OnceFunc(func() {
	for key, value := range map[string]string{
		"OTEL_GO_X_HTTP_METRICS_OPTIN":           "http.client.request.body.size,http.server.request.body.size,http.server.response.body.size",
		"OTEL_GO_X_HTTP_METRIC_ATTRIBUTES_OPTIN": "url.scheme",
	} {
		if _, set := os.LookupEnv(key); !set {
			_ = os.Setenv(key, value)
		}
	}
})

// clientSpanName is otelhttp's default before 0.73, which shortened it to the
// bare method.
func clientSpanName(_ string, r *http.Request) string { return "HTTP " + r.Method }

// InstrumentHandler wraps h so that every request it serves becomes a span
// named "<METHOD> <path>" and feeds the http.server.* metrics.
//
// The query string is kept out of the span. otelhttp 0.73 records it, and
// sign-in redirects carry their authorization code there.
func InstrumentHandler(h http.Handler, operation string, opts ...otelhttp.Option) http.Handler {
	keepOptInTelemetry()
	opts = append([]otelhttp.Option{
		otelhttp.WithSpanNameFormatter(func(_ string, r *http.Request) string {
			return r.Method + " " + r.URL.Path
		}),
	}, opts...)

	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// In place, not on a copy: otelhttp reads the matched route from this
		// request once the handler returns.
		if u, ok := r.Context().Value(fullURLKey{}).(*url.URL); ok {
			r.URL = u
		}
		h.ServeHTTP(w, r)
	})
	traced := otelhttp.NewHandler(inner, operation, opts...)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			stripped := *r.URL
			stripped.RawQuery = ""
			r = r.WithContext(context.WithValue(r.Context(), fullURLKey{}, r.URL))
			r.URL = &stripped
		}
		traced.ServeHTTP(w, r)
	})
}

// fullURLKey is the context key for the request URL with its query string.
type fullURLKey struct{}
