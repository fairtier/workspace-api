package server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/duckflight"
	queryv1 "github.com/fairtier/workspace-api/proto/query/v1"
	"github.com/fairtier/workspace-api/workspace"
)

type mockCustomerReader struct {
	getBySlug   func(ctx context.Context, slug string) (*workspace.Workspace, error)
	getByUserID func(ctx context.Context, userID core.UserID) (*workspace.Workspace, error)
}

func (m *mockCustomerReader) GetWorkspace(ctx context.Context, slug string) (*workspace.Workspace, error) {
	return m.getBySlug(ctx, slug)
}

func (m *mockCustomerReader) GetWorkspaceByUser(ctx context.Context, userID core.UserID) (*workspace.Workspace, error) {
	return m.getByUserID(ctx, userID)
}

type mockExecutor struct {
	execute func(ctx context.Context, endpoint, token, sql string, maxRows int) (*duckflight.Result, error)
}

func (m *mockExecutor) Execute(ctx context.Context, endpoint, token, sql string, maxRows int) (*duckflight.Result, error) {
	return m.execute(ctx, endpoint, token, sql, maxRows)
}

func authedCtx() context.Context {
	return core.ContextWithUserID(context.Background(), core.UserID("user-1"))
}

func provisionedCustomer() *workspace.Workspace {
	return &workspace.Workspace{
		DuckFlightURL:       "https://duckflight.customer-acme.example.com",
		DuckFlightAuthToken: "tok-1",
	}
}

// catalogLookup answers DescribeTable's catalog lookup (catalogTablesSQL)
// with the table raw.orders in catalog, or with no row when catalog is
// empty; other SQL goes to next.
func catalogLookup(catalog string, next func(sql string, maxRows int) (*duckflight.Result, error)) *mockExecutor {
	return &mockExecutor{execute: func(_ context.Context, _, _, sql string, maxRows int) (*duckflight.Result, error) {
		if strings.HasPrefix(sql, "SELECT r.i, t.table_catalog, t.table_schema, t.table_name FROM ") {
			if catalog == "" {
				return &duckflight.Result{}, nil
			}
			return &duckflight.Result{Rows: [][]any{{"0", catalog, "raw", "orders"}}}, nil
		}
		return next(sql, maxRows)
	}}
}

func queryServer(exec *mockExecutor) *QueryServer {
	return &QueryServer{
		Workspaces: &mockCustomerReader{
			getByUserID: func(context.Context, core.UserID) (*workspace.Workspace, error) {
				return provisionedCustomer(), nil
			},
		},
		Executor: exec,
	}
}

func TestExecuteQueryUnauthenticated(t *testing.T) {
	s := queryServer(&mockExecutor{})
	_, err := s.ExecuteQuery(context.Background(), connect.NewRequest(&queryv1.ExecuteQueryRequest{Sql: "SELECT 1"}))
	if connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("code = %v, want unauthenticated", connect.CodeOf(err))
	}
}

func TestExecuteQueryNotEnabled(t *testing.T) {
	s := &QueryServer{
		Workspaces: &mockCustomerReader{
			getByUserID: func(context.Context, core.UserID) (*workspace.Workspace, error) {
				return &workspace.Workspace{}, nil // no DuckFlight configured
			},
		},
		Executor: &mockExecutor{},
	}
	_, err := s.ExecuteQuery(authedCtx(), connect.NewRequest(&queryv1.ExecuteQueryRequest{Sql: "SELECT 1"}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("code = %v, want failed_precondition", connect.CodeOf(err))
	}
}

func TestExecuteQueryEmptySQL(t *testing.T) {
	s := queryServer(&mockExecutor{})
	_, err := s.ExecuteQuery(authedCtx(), connect.NewRequest(&queryv1.ExecuteQueryRequest{Sql: "   "}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("code = %v, want invalid_argument", connect.CodeOf(err))
	}
}

func TestExecuteQueryRowClampAndTenantBinding(t *testing.T) {
	tests := []struct {
		name      string
		requested int32
		wantMax   int
	}{
		{name: "zero means default", requested: 0, wantMax: 500},
		{name: "negative means default", requested: -5, wantMax: 500},
		{name: "in range passes through", requested: 200, wantMax: 200},
		{name: "above cap clamps", requested: 100000, wantMax: 1000},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotMax int
			exec := &mockExecutor{execute: func(_ context.Context, endpoint, token, sql string, maxRows int) (*duckflight.Result, error) {
				// Tenant binding: endpoint/token must come from the caller's
				// own customer record.
				if endpoint != "https://duckflight.customer-acme.example.com" || token != "tok-1" {
					t.Errorf("executor got endpoint=%q token=%q", endpoint, token)
				}
				gotMax = maxRows
				return &duckflight.Result{}, nil
			}}
			s := queryServer(exec)
			_, err := s.ExecuteQuery(authedCtx(), connect.NewRequest(&queryv1.ExecuteQueryRequest{Sql: "SELECT 1", MaxRows: tt.requested}))
			if err != nil {
				t.Fatalf("ExecuteQuery: %v", err)
			}
			if gotMax != tt.wantMax {
				t.Errorf("maxRows = %d, want %d", gotMax, tt.wantMax)
			}
		})
	}
}

func TestExecuteQueryResponseShape(t *testing.T) {
	exec := &mockExecutor{execute: func(context.Context, string, string, string, int) (*duckflight.Result, error) {
		return &duckflight.Result{
			Columns:   []duckflight.Column{{Name: "id", Type: "int64"}, {Name: "name", Type: "utf8"}},
			Rows:      [][]any{{"1", "alice"}, {"2", nil}},
			Truncated: true,
		}, nil
	}}
	s := queryServer(exec)
	resp, err := s.ExecuteQuery(authedCtx(), connect.NewRequest(&queryv1.ExecuteQueryRequest{Sql: "SELECT * FROM t"}))
	if err != nil {
		t.Fatalf("ExecuteQuery: %v", err)
	}
	if got := resp.Msg.RowCount; got != 2 {
		t.Errorf("RowCount = %d, want 2", got)
	}
	if !resp.Msg.Truncated {
		t.Error("Truncated = false, want true")
	}
	if len(resp.Msg.Columns) != 2 || resp.Msg.Columns[0].Name != "id" || resp.Msg.Columns[0].Type != "int64" {
		t.Errorf("Columns = %v", resp.Msg.Columns)
	}
	if resp.Msg.Rows[0] != `["1","alice"]` || resp.Msg.Rows[1] != `["2",null]` {
		t.Errorf("Rows = %v", resp.Msg.Rows)
	}
}

func TestListTables(t *testing.T) {
	exec := &mockExecutor{execute: func(_ context.Context, _, _, sql string, _ int) (*duckflight.Result, error) {
		if sql != listTablesSQL {
			t.Errorf("sql = %q, want the canned listTablesSQL", sql)
		}
		return &duckflight.Result{
			Rows: [][]any{{"raw", "orders"}, {"marts", "revenue"}},
		}, nil
	}}
	s := queryServer(exec)
	resp, err := s.ListTables(authedCtx(), connect.NewRequest(&queryv1.ListTablesRequest{}))
	if err != nil {
		t.Fatalf("ListTables: %v", err)
	}
	if len(resp.Msg.Tables) != 2 || resp.Msg.Tables[0].Namespace != "raw" || resp.Msg.Tables[0].Name != "orders" {
		t.Errorf("Tables = %v", resp.Msg.Tables)
	}
}

// Neither response can say it is incomplete, so a cut-off listing is an error,
// and an ordinary large warehouse has to fit.
func TestCatalogListingsAreWholeOrAnError(t *testing.T) {
	calls := map[string]func(s *QueryServer) (int, error){
		"ListTables": func(s *QueryServer) (int, error) {
			resp, err := s.ListTables(authedCtx(), connect.NewRequest(&queryv1.ListTablesRequest{}))
			if err != nil {
				return 0, err
			}
			return len(resp.Msg.Tables), nil
		},
		"DescribeTable": func(s *QueryServer) (int, error) {
			resp, err := s.DescribeTable(authedCtx(), connect.NewRequest(&queryv1.DescribeTableRequest{Namespace: "raw", Name: "orders"}))
			if err != nil {
				return 0, err
			}
			return len(resp.Msg.Columns), nil
		},
	}
	for name, call := range calls {
		for _, available := range []int{maxMaxRows + 10, maxCatalogRows + 1} {
			t.Run(fmt.Sprintf("%s/%d", name, available), func(t *testing.T) {
				exec := catalogLookup("lake", func(_ string, maxRows int) (*duckflight.Result, error) {
					row := []any{"a", "b", "YES"}
					if name == "ListTables" {
						row = row[:2]
					}
					return &duckflight.Result{
						Rows:      slices.Repeat([][]any{row}, min(available, maxRows)),
						Truncated: available > maxRows,
					}, nil
				})
				n, err := call(queryServer(exec))
				if available > maxCatalogRows {
					if connect.CodeOf(err) != connect.CodeResourceExhausted {
						t.Errorf("got %d entries, %v; want resource_exhausted", n, err)
					}
					return
				}
				if err != nil || n != available {
					t.Errorf("got %d entries, %v; want %d", n, err, available)
				}
			})
		}
	}
}

func TestDescribeTableEscapesIdentifiers(t *testing.T) {
	var sqls []string
	exec := &mockExecutor{execute: func(_ context.Context, _, _, sql string, _ int) (*duckflight.Result, error) {
		sqls = append(sqls, sql)
		if strings.HasPrefix(sql, "SELECT r.i") {
			return &duckflight.Result{Rows: [][]any{{"0", `la"ke`, `ra"w`, `orders'"; DROP TABLE x; --`}}}, nil
		}
		// DESCRIBE returns 6 columns: column_name, column_type, null, key,
		// default, extra. Only the first three are read.
		return &duckflight.Result{Rows: [][]any{
			{"id", "BIGINT", "YES", "PRI", nil, nil},
			{"name", "VARCHAR", "NO", nil, nil, nil},
		}}, nil
	}}
	s := queryServer(exec)
	resp, err := s.DescribeTable(authedCtx(), connect.NewRequest(&queryv1.DescribeTableRequest{
		Namespace: `ra"w`,
		Name:      `orders'"; DROP TABLE x; --`,
	}))
	if err != nil {
		t.Fatalf("DescribeTable: %v", err)
	}
	// The lookup takes the pair as string literals, single quotes doubled;
	// DESCRIBE forces the lazy Iceberg bind on the catalog entry found, by
	// its full name, with each identifier's double quotes doubled.
	want := []string{
		`SELECT r.i, t.table_catalog, t.table_schema, t.table_name FROM (VALUES ('0', 'ra"w', 'orders''"; DROP TABLE x; --')) AS r(i, s, n) JOIN information_schema.tables AS t ON lower(t.table_schema) = lower(r.s) AND lower(t.table_name) = lower(r.n) WHERE t.table_catalog NOT IN ('system', 'temp') QUALIFY row_number() OVER (PARTITION BY r.i ORDER BY t.table_catalog = current_database() DESC, (t.table_schema = r.s AND t.table_name = r.n) DESC, t.table_catalog, t.table_schema, t.table_name) = 1`,
		`DESCRIBE "la""ke"."ra""w"."orders'""; DROP TABLE x; --"`,
	}
	if !slices.Equal(sqls, want) {
		t.Errorf("sql = %q\nwant  %q", sqls, want)
	}
	if len(resp.Msg.Columns) != 2 {
		t.Fatalf("columns = %d, want 2", len(resp.Msg.Columns))
	}
	if c := resp.Msg.Columns[0]; c.Name != "id" || c.Type != "BIGINT" || !c.Nullable {
		t.Errorf("column[0] = %v", c)
	}
	if c := resp.Msg.Columns[1]; c.Name != "name" || c.Type != "VARCHAR" || c.Nullable {
		t.Errorf("column[1] = %v", c)
	}
}

// A pair the catalog does not list is never described: DuckDB would resolve
// DESCRIBE "<dir>/f"."csv" by a replacement scan to the local file
// <dir>/f.csv and answer its header (verified with DuckDB 2.0.1), so the
// only statement sent is the lookup, and the answer is NOT_FOUND.
func TestDescribeTableRefusesWhatTheCatalogDoesNotList(t *testing.T) {
	for _, pair := range [][2]string{
		{"/var/lib/workspace/f", "csv"},
		{"dir/f", "csv"},
		{"raw", "orders"},
		{"memory.dir/f", "csv"},
	} {
		var sqls []string
		exec := catalogLookup("", func(sql string, _ int) (*duckflight.Result, error) {
			sqls = append(sqls, sql)
			return &duckflight.Result{Rows: [][]any{{"secret_col", "BIGINT", "YES", nil, nil, nil}}}, nil
		})
		_, err := queryServer(exec).DescribeTable(authedCtx(), connect.NewRequest(&queryv1.DescribeTableRequest{Namespace: pair[0], Name: pair[1]}))
		if connect.CodeOf(err) != connect.CodeNotFound {
			t.Errorf("%q.%q: err = %v, want not_found", pair[0], pair[1], err)
		}
		if len(sqls) != 0 {
			t.Errorf("%q.%q: sent %q after the lookup found nothing", pair[0], pair[1], sqls)
		}
	}
}

// DuckDB resolves identifiers case-insensitively, so a caller's spelling
// finds the table (matched by lower()), and DESCRIBE names it as the
// catalog spells it: the caller's text never reaches the statement.
func TestDescribeTableUsesTheCatalogsSpelling(t *testing.T) {
	var sqls []string
	exec := &mockExecutor{execute: func(_ context.Context, _, _, sql string, _ int) (*duckflight.Result, error) {
		sqls = append(sqls, sql)
		if strings.HasPrefix(sql, "SELECT r.i") {
			return &duckflight.Result{Rows: [][]any{{"0", "lake", "Sales", "Orders"}}}, nil
		}
		return &duckflight.Result{Rows: [][]any{{"id", "BIGINT", "YES", nil, nil, nil}}}, nil
	}}
	_, err := queryServer(exec).DescribeTable(authedCtx(), connect.NewRequest(&queryv1.DescribeTableRequest{Namespace: "sales", Name: "orders"}))
	if err != nil {
		t.Fatal(err)
	}
	if len(sqls) != 2 || !strings.Contains(sqls[0], "(VALUES ('0', 'sales', 'orders'))") || sqls[1] != `DESCRIBE "lake"."Sales"."Orders"` {
		t.Errorf("sql = %q", sqls)
	}
}

func TestDescribeTableRequiresIdentifiers(t *testing.T) {
	s := queryServer(&mockExecutor{})
	_, err := s.DescribeTable(authedCtx(), connect.NewRequest(&queryv1.DescribeTableRequest{Namespace: "", Name: "t"}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("code = %v, want invalid_argument", connect.CodeOf(err))
	}
}

func TestQueryErrorMapping(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want connect.Code
	}{
		{name: "duckdb syntax error", err: status.Error(codes.InvalidArgument, `Parser Error: syntax error at or near "SELEC"`), want: connect.CodeInvalidArgument},
		{name: "catalog not found", err: status.Error(codes.NotFound, "Table with name nope does not exist"), want: connect.CodeInvalidArgument},
		{name: "statement timeout", err: status.Error(codes.DeadlineExceeded, "query exceeded time limit"), want: connect.CodeDeadlineExceeded},
		{name: "pool exhausted", err: status.Error(codes.ResourceExhausted, "pool acquire"), want: connect.CodeResourceExhausted},
		{name: "bad platform token", err: status.Error(codes.Unauthenticated, "invalid bearer token"), want: connect.CodeInternal},
		{name: "engine down", err: status.Error(codes.Unavailable, "connection refused"), want: connect.CodeUnavailable},
		{name: "context deadline", err: context.DeadlineExceeded, want: connect.CodeDeadlineExceeded},
		{name: "plain error", err: errors.New("dial duckflight: no such host"), want: connect.CodeUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := queryError(tt.err)
			if connect.CodeOf(got) != tt.want {
				t.Errorf("queryError(%v) code = %v, want %v", tt.err, connect.CodeOf(got), tt.want)
			}
		})
	}
}

func TestQueryErrorKeepsEngineMessage(t *testing.T) {
	err := queryError(status.Error(codes.InvalidArgument, `Binder Error: column "nope" not found`))
	var cerr *connect.Error
	if !errors.As(err, &cerr) {
		t.Fatalf("not a connect error: %v", err)
	}
	if cerr.Message() != `Binder Error: column "nope" not found` {
		t.Errorf("message = %q, want the engine message", cerr.Message())
	}
}
