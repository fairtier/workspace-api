package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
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
	// Iceberg schema.
	cols, err := s.describeRef(ctx, ref)
	if err != nil {
		return nil, err
	}
	resp := &queryv1.DescribeTableResponse{Columns: cols}
	return connect.NewResponse(resp), nil
}

// catalogTablesSQL finds each requested schema.table among the tables and
// views ListTables lists, matched case-insensitively (lower(), which folds more
// than DuckDB's ASCII-only resolution: a wider match, still only ever a listed
// table), and answers the catalog's own spelling, one row per request found,
// keyed by the request's index. When several match one request it prefers the
// default catalog (where an unqualified name resolves), then the exact
// spelling. One statement for any number of requests: each lookup lists the
// whole catalog, which on an Iceberg catalog is a round trip to it. The %s is
// the VALUES list of requests, each ('<index>', '<schema>', '<table>') with
// the strings escaped by escapeLiteral.
const catalogTablesSQL = `SELECT r.i, t.table_catalog, t.table_schema, t.table_name FROM (VALUES %s) AS r(i, s, n) JOIN information_schema.tables AS t ON lower(t.table_schema) = lower(r.s) AND lower(t.table_name) = lower(r.n) WHERE t.table_catalog NOT IN ('system', 'temp') QUALIFY row_number() OVER (PARTITION BY r.i ORDER BY t.table_catalog = current_database() DESC, (t.table_schema = r.s AND t.table_name = r.n) DESC, t.table_catalog, t.table_schema, t.table_name) = 1`

// tableName is a table as a caller names it: untrusted text.
type tableName struct{ namespace, name string }

// catalogRef is a table as the catalog names it.
type catalogRef struct{ catalog, schema, name string }

// catalogTable returns the table namespace.name as the catalog lists it, or
// NOT_FOUND when it lists none: whatever is not a listed table or view is
// never described.
func (s *QueryServer) catalogTable(ctx context.Context, namespace, name string) (catalogRef, error) {
	refs, err := s.catalogTables(ctx, []tableName{{namespace: namespace, name: name}})
	if err != nil {
		return catalogRef{}, err
	}
	if refs[0] == (catalogRef{}) {
		return catalogRef{}, connect.NewError(connect.CodeNotFound, fmt.Errorf("no table %s.%s in the catalog", namespace, name))
	}
	return refs[0], nil
}

// catalogTables looks up every name in one statement (catalogTablesSQL) and
// returns, at each name's index, the table as the catalog lists it, or the
// zero catalogRef when it lists none.
func (s *QueryServer) catalogTables(ctx context.Context, names []tableName) ([]catalogRef, error) {
	out := make([]catalogRef, len(names))
	if len(names) == 0 {
		return out, nil
	}
	values := make([]string, len(names))
	for i, n := range names {
		values[i] = fmt.Sprintf("('%d', '%s', '%s')", i, escapeLiteral(n.namespace), escapeLiteral(n.name))
	}
	res, err := s.executeWhole(ctx, fmt.Sprintf(catalogTablesSQL, strings.Join(values, ", ")))
	if err != nil {
		return nil, err
	}
	for _, row := range res.Rows {
		i, ok := rowIndex(row, 4, len(names))
		if !ok {
			continue
		}
		c, _ := row[1].(string)
		sc, _ := row[2].(string)
		t, _ := row[3].(string)
		if c != "" && sc != "" && t != "" {
			out[i] = catalogRef{catalog: c, schema: sc, name: t}
		}
	}
	return out, nil
}

// describeSQL is DESCRIBE of one catalog entry by its full name.
// Identifiers reach an identifier position, so the injection surface is the
// double-quote (doubled by escapeIdentifier).
func describeSQL(ref catalogRef) string {
	return fmt.Sprintf(`DESCRIBE "%s"."%s"."%s"`,
		escapeIdentifier(ref.catalog), escapeIdentifier(ref.schema), escapeIdentifier(ref.name))
}

// describeRef describes one catalog entry.
func (s *QueryServer) describeRef(ctx context.Context, ref catalogRef) ([]*queryv1.ColumnSchema, error) {
	res, err := s.executeWhole(ctx, describeSQL(ref))
	if err != nil {
		return nil, err
	}
	// DESCRIBE columns: column_name, column_type, null, key, default, extra.
	var out []*queryv1.ColumnSchema
	for _, row := range res.Rows {
		if len(row) < 3 {
			continue
		}
		out = append(out, describedColumn(row[0], row[1], row[2]))
	}
	return out, nil
}

func describedColumn(name, typ, nullable any) *queryv1.ColumnSchema {
	n, _ := name.(string)
	t, _ := typ.(string)
	null, _ := nullable.(string)
	return &queryv1.ColumnSchema{Name: n, Type: t, Nullable: strings.EqualFold(null, "YES")}
}

// describeStatements is how many statements describeMany splits its refs
// over, run in parallel: DuckDB binds the DESCRIBEs of one statement one after
// another (17 Iceberg tables took 11 s on a small machine), so one statement
// for 20 tables would be as slow as the old one-by-one path without its
// parallelism. It is also the most statements describeMany has in flight on
// its fallback: each statement's tables are then described one after another.
const describeStatements = 4

// describeChunk is how many refs each of describeMany's statements holds.
func describeChunk(n int) int {
	return (n + describeStatements - 1) / describeStatements
}

// describeMany describes catalog entries in at most describeStatements
// statements, run in parallel, each a UNION ALL of DESCRIBE subqueries; a
// DESCRIBE subquery forces the lazy Iceberg bind as a plain DESCRIBE does
// (checked on a DuckFlight over a Lakekeeper catalog: the real columns, not
// the placeholder). The answer holds each ref's columns at its index, in
// column order, and nil for a ref that could not be described. When a
// statement fails because one of its tables does not bind (which fails the
// whole statement), each of its refs is described on its own. When it fails
// in a way one-by-one statements would only repeat (a timeout, the engine
// unreachable), its refs are left nil. The error is an answer only when every
// statement failed.
func (s *QueryServer) describeMany(ctx context.Context, refs []catalogRef) ([][]*queryv1.ColumnSchema, error) {
	out := make([][]*queryv1.ColumnSchema, len(refs))
	if len(refs) == 0 {
		return out, nil
	}
	size := describeChunk(len(refs))
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	statements, failed := 0, 0
	for start := 0; start < len(refs); start += size {
		statements++
		chunk := refs[start:min(start+size, len(refs))]
		wg.Add(1)
		go func() {
			defer wg.Done()
			cols, err := s.describeBatch(ctx, chunk)
			if err != nil && !repeatsOneByOne(ctx, err) {
				cols, err = s.describeEach(ctx, chunk), nil
			}
			if err != nil {
				mu.Lock()
				failed++
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
				return
			}
			copy(out[start:], cols)
		}()
	}
	wg.Wait()
	if failed == statements {
		return nil, firstErr
	}
	return out, nil
}

// repeatsOneByOne reports whether a failed describeBatch would fail the same
// way table by table, so that falling back would only cost time.
func repeatsOneByOne(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return true
	}
	switch connect.CodeOf(err) {
	case connect.CodeDeadlineExceeded, connect.CodeCanceled, connect.CodeUnavailable,
		connect.CodeUnauthenticated, connect.CodeFailedPrecondition:
		return true
	default:
		return false
	}
}

// describeBatch is one of describeMany's statements. row_number() OVER ()
// numbers each DESCRIBE's rows in the order DuckDB returns them, which is
// column order (held for 6000-column tables at 16 threads on DuckDB 2.0.1);
// the ORDER BY keeps that order through the UNION ALL.
func (s *QueryServer) describeBatch(ctx context.Context, refs []catalogRef) ([][]*queryv1.ColumnSchema, error) {
	parts := make([]string, len(refs))
	for i, ref := range refs {
		parts[i] = fmt.Sprintf(`SELECT %d AS i, row_number() OVER () AS k, column_name, column_type, "null" FROM (%s)`, i, describeSQL(ref))
	}
	sql := `SELECT CAST(i AS VARCHAR), column_name, column_type, "null" FROM (` + strings.Join(parts, " UNION ALL ") + `) ORDER BY i, k`
	res, err := s.executeWhole(ctx, sql)
	if err != nil {
		return nil, err
	}
	out := make([][]*queryv1.ColumnSchema, len(refs))
	for _, row := range res.Rows {
		if i, ok := rowIndex(row, 4, len(refs)); ok {
			out[i] = append(out[i], describedColumn(row[1], row[2], row[3]))
		}
	}
	return out, nil
}

// describeEach is describeMany's fallback for one statement's refs: each on
// its own, one after another (the other statements run alongside), a failure
// left nil.
func (s *QueryServer) describeEach(ctx context.Context, refs []catalogRef) [][]*queryv1.ColumnSchema {
	out := make([][]*queryv1.ColumnSchema, len(refs))
	for i, ref := range refs {
		if ctx.Err() != nil {
			break
		}
		if cols, err := s.describeRef(ctx, ref); err == nil {
			out[i] = cols
		}
	}
	return out
}

// rowIndex reads the request index a batched statement answers first, as a
// string, in a row of width columns; ok is false for a row that does not
// answer one of n requests.
func rowIndex(row []any, width, n int) (int, bool) {
	if len(row) != width {
		return 0, false
	}
	idx, _ := row[0].(string)
	i, err := strconv.Atoi(idx)
	if err != nil || i < 0 || i >= n {
		return 0, false
	}
	return i, true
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
