package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/duckflight"
	queryv1 "github.com/fairtier/workspace-api/proto/query/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// Row caps for ExecuteQuery. The cap is the payload-size guard: the response
// is a unary Connect message, so "rows" is the only unbounded dimension.
const (
	defaultMaxRows = 500
	maxMaxRows     = 1000
)

// maxCatalogRows bounds ListTables and DescribeTable. It is a backstop against
// an unreasonable response, not a page size: going over it is an error, because
// neither response can say that it is incomplete.
const maxCatalogRows = 50_000

// queryTimeout bounds the whole engine round-trip. DuckFlight enforces its
// own 60s statement timeout; staying above it lets the engine's own (more
// specific) error reach the user instead of a generic deadline here.
const queryTimeout = 65 * time.Second

// MaxStatementTimeout is the longest StatementTimeout a QueryServer takes:
// the Console's own bound. A longer one would promise more than the engine
// gives anyone.
const MaxStatementTimeout = queryTimeout

// QueryServer proxies SQL from the Console to the tenant's DuckFlight engine.
// The endpoint and token are resolved server-side from the caller's own
// customer record — no request field can address another tenant's box.
type QueryServer struct {
	Workspaces workspace.Resolver
	Executor   duckflight.Executor
	// ReadOnly, when set, runs every statement of this server in a DuckFlight
	// read-only session (or refuses / falls back, as ReadOnlySessions
	// describes). Set on the instance that backs MCP only; the Console's
	// QueryServer leaves it nil and stays read-write.
	ReadOnly *ReadOnlySessions
	// StatementTimeout, when set, is this server's own, tighter limit on each
	// statement, in place of queryTimeout (and capped at it). Set on the
	// instance that backs MCP (MCP_QUERY_TIMEOUT): an agent's query gets less
	// time than a person's in the Console. The deadline travels to DuckFlight
	// with the call (gRPC's grpc-timeout), which cancels the DuckDB query on
	// it, so it bounds the engine's work and not only this server's wait.
	StatementTimeout time.Duration
}

// Timeout is how long one statement of this server may take.
func (s *QueryServer) Timeout() time.Duration {
	if s.StatementTimeout > 0 && s.StatementTimeout < queryTimeout {
		return s.StatementTimeout
	}
	return queryTimeout
}

// engine resolves the caller's DuckFlight endpoint. It is the tenant-binding
// choke point every RPC in this service goes through.
func (s *QueryServer) engine(ctx context.Context) (engineTarget, error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return engineTarget{}, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return engineTarget{}, domainError(err)
	}
	// The dial URL, not the advertised one: on a box they differ, and this is
	// the side that has to connect.
	t := engineTarget{endpoint: ws.DuckFlightServiceURL(), token: ws.DuckFlightAuthToken}
	if s.ReadOnly != nil {
		// Only the read-only path may use the read-only credential, and it
		// alone is enough for it.
		t.readOnlyToken = ws.DuckFlightReadOnlyAuthToken
	}
	if t.endpoint == "" || (t.token == "" && t.readOnlyToken == "") {
		return engineTarget{}, connect.NewError(connect.CodeFailedPrecondition, errors.New("the query engine is not enabled for this workspace"))
	}
	return t, nil
}

func (s *QueryServer) execute(ctx context.Context, sql string, maxRows int) (*duckflight.Result, error) {
	t, err := s.engine(ctx)
	if err != nil {
		return nil, err
	}
	limit := s.Timeout()
	tctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	var res *duckflight.Result
	if s.ReadOnly != nil {
		res, err = s.ReadOnly.execute(tctx, s.Executor, t, sql, maxRows)
	} else if res, err = s.Executor.Execute(tctx, t.endpoint, t.token, sql, maxRows); err != nil {
		err = queryError(err)
	}
	if err != nil && limit < queryTimeout && connect.CodeOf(err) == connect.CodeDeadlineExceeded &&
		errors.Is(tctx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
		// This server's own limit, not the engine's or the caller's: say
		// which, so the caller narrows the query instead of retrying it.
		return nil, connect.NewError(connect.CodeDeadlineExceeded, fmt.Errorf(
			"the query ran longer than the %s this query service allows a statement; filter or aggregate more, or query a smaller table", limit))
	}
	return res, err
}

// executeWhole is execute for a listing whose response has no way to say that
// rows are missing, so a truncated result is an error.
func (s *QueryServer) executeWhole(ctx context.Context, sql string) (*duckflight.Result, error) {
	res, err := s.execute(ctx, sql, maxCatalogRows)
	if err != nil {
		return nil, err
	}
	if res.Truncated {
		return nil, connect.NewError(connect.CodeResourceExhausted, fmt.Errorf("the catalog listing is longer than %d entries", maxCatalogRows))
	}
	return res, nil
}

// AgentSQLMode reports what keeps this server's SQL read-only for the
// caller's workspace, and why when it is not the engine. Without ReadOnly it
// is AgentSQLGuardOnly: nothing in the engine confines the statement.
func (s *QueryServer) AgentSQLMode(ctx context.Context) (AgentSQLMode, string) {
	t, err := s.engine(ctx)
	if err != nil {
		return AgentSQLUnknown, err.Error()
	}
	if s.ReadOnly == nil {
		return AgentSQLGuardOnly, "read-only sessions are not configured for this query service"
	}
	return s.ReadOnly.mode(ctx, t)
}

// ProbeAgentSQLMode asks the engine of ws, as AgentSQLMode does, without a
// caller: for the startup log line.
func (s *QueryServer) ProbeAgentSQLMode(ctx context.Context, ws *workspace.Workspace) (AgentSQLMode, string) {
	if s.ReadOnly == nil {
		return AgentSQLGuardOnly, "read-only sessions are not configured for this query service"
	}
	t := engineTarget{endpoint: ws.DuckFlightServiceURL(), token: ws.DuckFlightAuthToken, readOnlyToken: ws.DuckFlightReadOnlyAuthToken}
	if t.endpoint == "" || (t.token == "" && t.readOnlyToken == "") {
		return AgentSQLUnknown, "the query engine is not enabled for this workspace"
	}
	return s.ReadOnly.mode(ctx, t)
}

func (s *QueryServer) ExecuteQuery(ctx context.Context, req *connect.Request[queryv1.ExecuteQueryRequest]) (*connect.Response[queryv1.ExecuteQueryResponse], error) {
	if strings.TrimSpace(req.Msg.Sql) == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("sql must not be empty"))
	}
	maxRows := int(req.Msg.MaxRows)
	switch {
	case maxRows <= 0:
		maxRows = defaultMaxRows
	case maxRows > maxMaxRows:
		maxRows = maxMaxRows
	}

	start := time.Now()
	res, err := s.execute(ctx, req.Msg.Sql, maxRows)
	if err != nil {
		return nil, err
	}

	resp := &queryv1.ExecuteQueryResponse{
		RowCount:   int64(len(res.Rows)),
		Truncated:  res.Truncated,
		DurationMs: time.Since(start).Milliseconds(),
	}
	for _, c := range res.Columns {
		resp.Columns = append(resp.Columns, &queryv1.ColumnInfo{Name: c.Name, Type: c.Type})
	}
	for _, row := range res.Rows {
		enc, err := json.Marshal(row)
		if err != nil {
			return nil, connect.NewError(connect.CodeInternal, fmt.Errorf("encode row: %w", err))
		}
		resp.Rows = append(resp.Rows, string(enc))
	}
	return connect.NewResponse(resp), nil
}

// listTablesSQL is constant — ListTables takes no user input at all.
// system/temp are DuckDB's own internal catalogs.
const listTablesSQL = `SELECT table_schema, table_name FROM information_schema.tables WHERE table_catalog NOT IN ('system', 'temp') ORDER BY table_schema, table_name`

func (s *QueryServer) ListTables(ctx context.Context, _ *connect.Request[queryv1.ListTablesRequest]) (*connect.Response[queryv1.ListTablesResponse], error) {
	res, err := s.executeWhole(ctx, listTablesSQL)
	if err != nil {
		return nil, err
	}
	resp := &queryv1.ListTablesResponse{}
	for _, row := range res.Rows {
		if len(row) != 2 {
			continue
		}
		ns, _ := row[0].(string)
		name, _ := row[1].(string)
		resp.Tables = append(resp.Tables, &queryv1.TableRef{Namespace: ns, Name: name})
	}
	return connect.NewResponse(resp), nil
}

func (s *QueryServer) DescribeTable(ctx context.Context, req *connect.Request[queryv1.DescribeTableRequest]) (*connect.Response[queryv1.DescribeTableResponse], error) {
	if req.Msg.Namespace == "" || req.Msg.Name == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("namespace and name are required"))
	}
	// The pair must name a table or view the catalog lists (the ListTables
	// source) before anything is described. DESCRIBE of a name DuckDB cannot
	// bind falls back to a replacement scan, which joins the parts into a
	// file path: DESCRIBE "dir/f"."csv" would read the header of a local
	// file, fully qualified names included. What is described is the entry
	// found, by its full name as the catalog spells it, so the caller's
	// text never reaches DESCRIBE.
	ref, err := s.catalogTable(ctx, req.Msg.Namespace, req.Msg.Name)
	if err != nil {
		return nil, err
	}
	// DESCRIBE — not information_schema.columns — because the box attaches the
	// Iceberg (Lakekeeper) catalog with DuckDB's iceberg extension, which binds
	// tables *lazily*: until a table is first referenced, its catalog entry is a
	// placeholder single column `__ UNKNOWN`, and information_schema faithfully
	// reports that placeholder. DESCRIBE forces the bind, reading the real
	// Iceberg schema. Identifiers reach an identifier position here, so the
	// injection surface is the double-quote (doubled by escapeIdentifier).
	sql := fmt.Sprintf(
		`DESCRIBE "%s"."%s"."%s"`,
		escapeIdentifier(ref.catalog), escapeIdentifier(ref.schema), escapeIdentifier(ref.name),
	)
	res, err := s.executeWhole(ctx, sql)
	if err != nil {
		return nil, err
	}
	// DESCRIBE columns: column_name, column_type, null, key, default, extra.
	resp := &queryv1.DescribeTableResponse{}
	for _, row := range res.Rows {
		if len(row) < 3 {
			continue
		}
		name, _ := row[0].(string)
		typ, _ := row[1].(string)
		nullable, _ := row[2].(string)
		resp.Columns = append(resp.Columns, &queryv1.ColumnSchema{
			Name:     name,
			Type:     typ,
			Nullable: strings.EqualFold(nullable, "YES"),
		})
	}
	return connect.NewResponse(resp), nil
}

// catalogTableSQL finds schema.table among the tables and views ListTables
// lists, matched case-insensitively (lower(), which folds more than
// DuckDB's ASCII-only resolution: a wider match, still only ever a listed
// table), and answers the catalog's own spelling. When several match it prefers the
// default catalog (where an unqualified name resolves), then the exact
// spelling. Each %s is a string literal escaped by escapeLiteral: schema,
// table, schema, table.
const catalogTableSQL = `SELECT table_catalog, table_schema, table_name FROM information_schema.tables WHERE table_catalog NOT IN ('system', 'temp') AND lower(table_schema) = lower('%s') AND lower(table_name) = lower('%s') ORDER BY table_catalog = current_database() DESC, (table_schema = '%s' AND table_name = '%s') DESC, table_catalog, table_schema, table_name LIMIT 1`

// catalogRef is a table as the catalog names it.
type catalogRef struct{ catalog, schema, name string }

// catalogTable returns the table namespace.name as the catalog lists it, or
// NOT_FOUND when it lists none: whatever is not a listed table or view is
// never described.
func (s *QueryServer) catalogTable(ctx context.Context, namespace, name string) (catalogRef, error) {
	ns, n := escapeLiteral(namespace), escapeLiteral(name)
	res, err := s.executeWhole(ctx, fmt.Sprintf(catalogTableSQL, ns, n, ns, n))
	if err != nil {
		return catalogRef{}, err
	}
	if len(res.Rows) == 1 && len(res.Rows[0]) == 3 {
		c, _ := res.Rows[0][0].(string)
		sc, _ := res.Rows[0][1].(string)
		t, _ := res.Rows[0][2].(string)
		if c != "" && sc != "" && t != "" {
			return catalogRef{catalog: c, schema: sc, name: t}, nil
		}
	}
	return catalogRef{}, connect.NewError(connect.CodeNotFound, fmt.Errorf("no table %s.%s in the catalog", namespace, name))
}

// escapeLiteral makes s safe inside a single-quoted SQL string literal
// (DuckDB's standard strings: no backslash escapes).
func escapeLiteral(s string) string {
	return strings.ReplaceAll(s, `'`, `''`)
}

// escapeIdentifier makes s safe inside a double-quoted SQL identifier.
func escapeIdentifier(s string) string {
	return strings.ReplaceAll(s, `"`, `""`)
}

// queryError translates a DuckFlight gRPC error into a Connect error the
// Console can show. DuckFlight already picks meaningful codes (DuckDB parse/
// binder errors → InvalidArgument, statement timeout → DeadlineExceeded), so
// this is mostly a code-space translation, keeping the engine's message.
func queryError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return connect.NewError(connect.CodeDeadlineExceeded, errors.New("query timed out"))
	}
	st, ok := status.FromError(err)
	if !ok {
		return connect.NewError(connect.CodeUnavailable, fmt.Errorf("query engine: %w", err))
	}
	msg := errors.New(st.Message())
	switch st.Code() {
	case codes.InvalidArgument, codes.NotFound:
		// DuckDB syntax/binder/catalog errors — the user's SQL, shown inline.
		return connect.NewError(connect.CodeInvalidArgument, msg)
	case codes.DeadlineExceeded:
		return connect.NewError(connect.CodeDeadlineExceeded, msg)
	case codes.Canceled:
		return connect.NewError(connect.CodeCanceled, msg)
	case codes.ResourceExhausted:
		return connect.NewError(connect.CodeResourceExhausted, msg)
	case codes.Unauthenticated, codes.PermissionDenied:
		// The platform's token was rejected — a provisioning problem, not the
		// caller's fault. Don't surface "unauthenticated" to a logged-in user.
		return connect.NewError(connect.CodeInternal, errors.New("query engine rejected platform credentials"))
	case codes.Unavailable:
		return connect.NewError(connect.CodeUnavailable, errors.New("query engine unreachable"))
	default:
		return connect.NewError(connect.CodeInternal, msg)
	}
}
