// Package duckflight is a thin FlightSQL client for the per-customer
// DuckFlight query engine. It exists so the QueryService handler can execute
// SQL over gRPC without touching Arrow types directly (and so tests can mock
// the whole engine behind [Executor]).
package duckflight

import (
	"context"
	"crypto/tls"
	"fmt"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.41.0"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// closeSessionTimeout bounds how long a finished query waits for its session
// to be closed. It only runs out when the engine stopped answering, and then
// the engine's own idle timeout ends the session.
const closeSessionTimeout = 5 * time.Second

// tracer names this package as the instrumentation scope for the query spans.
var tracer = otel.Tracer("github.com/fairtier/workspace-api/duckflight")

// Column describes one result column.
type Column struct {
	Name string
	Type string
}

// Result is a fully materialized, row-capped query result. Row values are
// JSON-marshalable Go values as produced by rowValue.
type Result struct {
	Columns   []Column
	Rows      [][]any
	Truncated bool
}

// Executor runs a SQL statement against a DuckFlight endpoint. Implemented by
// [Client]; mocked in handler tests.
type Executor interface {
	Execute(ctx context.Context, endpoint, token, sql string, maxRows int) (*Result, error)
}

// Client is the real FlightSQL-backed Executor. It dials per request: the
// TLS+HTTP/2 handshake is negligible next to interactive query latency, and a
// fresh dial can never hold a stale endpoint/token after a box is
// re-provisioned.
//
// Every statement gets a DuckFlight session of its own, which is closed when
// the statement is done (see fetch). Sessions are not reused on purpose: one
// holds the settings, temporary tables and open transactions its SQL left
// behind, and those must not reach the next caller. A script of several
// statements is one Execute, so it runs in one session.
type Client struct{}

// NewClient returns a per-request-dialing Executor.
func NewClient() *Client { return &Client{} }

// bearerCreds injects the DuckFlight static bearer token into every RPC
// (DuckFlight validates `authorization: Bearer <token>` per call; the Flight
// Handshake flow is only for its basic-auth backend).
//
// requireTLS mirrors the transport rather than being a constant: gRPC refuses
// per-RPC credentials that demand transport security on an insecure
// connection, so a plaintext in-cluster dial has to say so or the token is
// rejected before it ever leaves this process.
type bearerCreds struct {
	token      string
	requireTLS bool
}

func (b bearerCreds) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + b.token}, nil
}

func (b bearerCreds) RequireTransportSecurity() bool { return b.requireTLS }

// Execute runs sql and reads at most maxRows rows, setting Result.Truncated
// when more were available.
func (c *Client) Execute(ctx context.Context, endpoint, token, sql string, maxRows int) (_ *Result, err error) {
	// The statement text is the customer's data — it names their tables and can
	// carry literals out of their warehouse — so it never goes on the span.
	// Its length does: a query that takes a long time because it is enormous
	// looks different from one that is slow because the engine is.
	ctx, span := tracer.Start(ctx, "duckflight.Execute", trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			semconv.DBSystemNameKey.String("duckdb"),
			semconv.DBOperationName("query"),
			attribute.Int("db.query.length", len(sql)),
			attribute.Int("db.response.max_rows", maxRows),
		))
	defer func() {
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
	}()

	readOnly := IsReadOnly(ctx)
	span.SetAttributes(attribute.Bool("duckflight.read_only", readOnly))
	fc, err := dial(ctx, endpoint, token)
	if err != nil {
		return nil, err
	}
	defer func() { _ = fc.Close() }()

	if readOnly {
		ctx = withReadOnlyHeader(ctx)
		if err := verifyReadOnly(ctx, fc); err != nil {
			return nil, err
		}
	}
	info, err := fc.Execute(ctx, sql)
	if err != nil {
		return nil, readOnlyRefusal(readOnly, err)
	}
	res, err := c.fetch(ctx, fc, info, maxRows)
	if err != nil {
		return nil, err
	}
	span.SetAttributes(
		attribute.Int("db.response.returned_rows", len(res.Rows)),
		attribute.Bool("db.response.truncated", res.Truncated),
	)
	return res, nil
}

// fetch runs the statement behind info, reads at most maxRows of its rows and
// closes the session it ran in, whether it succeeded, failed, was cancelled or
// timed out.
//
// DuckFlight opens the session, and takes a connection out of its small pool
// for it, when the first ticket is fetched. A session nobody closes keeps that
// connection for minutes after the client has gone.
func (c *Client) fetch(ctx context.Context, fc *flightsql.Client, info *flight.FlightInfo, maxRows int) (*Result, error) {
	qctx, cancel := context.WithCancel(ctx)
	defer func() {
		// The stream has to end first: a truncated result leaves it open, and
		// the engine closes a session only after its last call has returned.
		cancel()
		closeSession(ctx, fc)
	}()

	res := &Result{}
	for _, ep := range info.Endpoint {
		if err := c.readEndpoint(qctx, fc, ep.Ticket, maxRows, res); err != nil {
			return nil, err
		}
		if res.Truncated {
			break
		}
	}
	return res, nil
}

// closeSession ends the caller's session on the engine. ctx supplies the
// request metadata (the read-only header decides which of the engine's two
// instances is meant); its cancellation is ignored, because a cancelled query
// is exactly one whose session has to go. A failure does not change the result
// of the query, so it is only noted on the span.
func closeSession(ctx context.Context, fc *flightsql.Client) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), closeSessionTimeout)
	defer cancel()
	if _, err := fc.Client.CloseSession(ctx, &flight.CloseSessionRequest{}); err != nil {
		trace.SpanFromContext(ctx).AddEvent("duckflight.close_session.failed",
			trace.WithAttributes(attribute.String("error", err.Error())))
	}
}

func dial(ctx context.Context, endpoint, token string) (*flightsql.Client, error) {
	addr, plaintext := normalizeAddr(endpoint)
	transport := credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	if plaintext {
		transport = insecure.NewCredentials()
	}
	// The session cookie names this client's session. Without it DuckFlight
	// goes by the network address, which behind a proxy is the proxy's, so
	// closing "our" session could close somebody else's.
	fc, err := flightsql.NewClientCtx(ctx, addr, nil, []flight.ClientMiddleware{flight.NewClientCookieMiddleware()},
		grpc.WithTransportCredentials(transport),
		grpc.WithPerRPCCredentials(bearerCreds{token: token, requireTLS: !plaintext}),
	)
	if err != nil {
		return nil, fmt.Errorf("dial duckflight: %w", err)
	}
	return fc, nil
}

// readEndpoint drains one Flight endpoint into res, populating columns on the
// first endpoint and stopping early (setting res.Truncated) once maxRows rows
// have been collected across all endpoints.
func (c *Client) readEndpoint(ctx context.Context, fc *flightsql.Client, ticket *flight.Ticket, maxRows int, res *Result) error {
	rdr, err := fc.DoGet(ctx, ticket)
	if err != nil {
		return err
	}
	defer rdr.Release()

	if res.Columns == nil {
		for _, f := range rdr.Schema().Fields() {
			res.Columns = append(res.Columns, Column{Name: f.Name, Type: f.Type.String()})
		}
	}
	for rdr.Next() {
		if appendRecord(rdr.RecordBatch(), maxRows, res) {
			res.Truncated = true
			return nil
		}
	}
	return rdr.Err()
}

// appendRecord appends rec's rows to res, returning true if maxRows was hit
// (leaving the remaining rows unread).
func appendRecord(rec arrow.RecordBatch, maxRows int, res *Result) bool {
	for row := 0; row < int(rec.NumRows()); row++ {
		if len(res.Rows) >= maxRows {
			return true
		}
		vals := make([]any, rec.NumCols())
		for col := 0; col < int(rec.NumCols()); col++ {
			vals[col] = rowValue(rec.Column(col), row)
		}
		res.Rows = append(res.Rows, vals)
	}
	return false
}

// normalizeAddr turns a DuckFlight URL into a gRPC dial target, and reports
// whether it must be dialed without TLS.
//
// Provisioning emits two shapes: `grpc://host:443` (shared substrate) and
// `https://host` (dedicated box) — both TLS at the edge, which terminates and
// speaks h2c to the backend. Workspace.DuckFlightDialURL adds a third,
// `http://duckflight:31337`: that same h2c backend with no edge in front of
// it. So only `http://` selects plaintext. `grpc://` deliberately does not,
// even though the Arrow convention says otherwise — it is the scheme the
// shared substrate already has stored, over TLS, and this is not the change
// that flips it.
func normalizeAddr(endpoint string) (addr string, plaintext bool) {
	addr = endpoint
	if rest, ok := strings.CutPrefix(addr, "http://"); ok {
		addr, plaintext = rest, true
	} else {
		for _, p := range []string{"grpc://", "grpc+tls://", "https://"} {
			if rest, ok := strings.CutPrefix(addr, p); ok {
				addr = rest
				break
			}
		}
	}
	addr = strings.TrimSuffix(strings.TrimSpace(addr), "/")
	if !strings.Contains(addr, ":") {
		if plaintext {
			addr += ":80"
		} else {
			addr += ":443"
		}
	}
	return addr, plaintext
}
