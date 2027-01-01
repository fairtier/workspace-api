package server

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/duckflight"
	"github.com/fairtier/workspace-api/workspace"
)

// catalogEngine is a fake DuckFlight holding the tables raw.t00..raw.tNN in
// the catalog "lake", answering the statements the query service sends for a
// listing, a catalog lookup and DESCRIBE, one at a time or batched. It counts
// what it is sent, by kind.
type catalogEngine struct {
	mu     sync.Mutex
	tables map[string]bool // "raw.t00"
	calls  map[string]int  // kind -> statements
	sqls   []string
	// failBatch fails a batched DESCRIBE with this error: every one, or with
	// failOne set the one holding that table. failOne also fails the single
	// DESCRIBE of that table.
	failBatch error
	failOne   string
	// batchGate, when set, runs before each batched DESCRIBE, outside the
	// engine's lock.
	batchGate func()
}

func newCatalogEngine(n int) *catalogEngine {
	e := &catalogEngine{tables: map[string]bool{}, calls: map[string]int{}}
	for i := range n {
		e.tables[fmt.Sprintf("raw.t%02d", i)] = true
	}
	return e
}

var (
	lookupValueRe = regexp.MustCompile(`\('(\d+)', '((?:[^']|'')*)', '((?:[^']|'')*)'\)`)
	batchPartRe   = regexp.MustCompile(`SELECT (\d+) AS i, row_number\(\) OVER \(\) AS k, column_name, column_type, "null" FROM \(DESCRIBE "lake"\."([^"]*)"\."([^"]*)"\)`)
	describeOneRe = regexp.MustCompile(`^DESCRIBE "lake"\."([^"]*)"\."([^"]*)"$`)
)

func (e *catalogEngine) executor() *mockExecutor {
	return &mockExecutor{execute: func(_ context.Context, _, _, sql string, _ int) (*duckflight.Result, error) {
		if e.batchGate != nil && strings.HasPrefix(sql, `SELECT CAST(i AS VARCHAR), column_name`) {
			e.batchGate()
		}
		e.mu.Lock()
		defer e.mu.Unlock()
		e.sqls = append(e.sqls, sql)
		cols := [][]any{{"id", "BIGINT", "NO"}, {"amount", "DOUBLE", "YES"}}
		switch {
		case sql == listTablesSQL:
			e.calls["list"]++
			res := &duckflight.Result{}
			for i := range len(e.tables) {
				res.Rows = append(res.Rows, []any{"raw", fmt.Sprintf("t%02d", i)})
			}
			return res, nil
		case strings.HasPrefix(sql, "SELECT r.i, t.table_catalog"):
			e.calls["lookup"]++
			res := &duckflight.Result{}
			for _, m := range lookupValueRe.FindAllStringSubmatch(sql, -1) {
				if e.tables[m[2]+"."+m[3]] {
					res.Rows = append(res.Rows, []any{m[1], "lake", m[2], m[3]})
				}
			}
			return res, nil
		case strings.HasPrefix(sql, `SELECT CAST(i AS VARCHAR), column_name`):
			e.calls["describe"]++
			if e.failBatch != nil && (e.failOne == "" || strings.Contains(sql, `"`+e.failOne+`"`)) {
				return nil, e.failBatch
			}
			res := &duckflight.Result{}
			for _, m := range batchPartRe.FindAllStringSubmatch(sql, -1) {
				for _, c := range cols {
					res.Rows = append(res.Rows, []any{m[1], c[0], c[1], c[2]})
				}
			}
			return res, nil
		case strings.HasPrefix(sql, "DESCRIBE "):
			e.calls["describe"]++
			m := describeOneRe.FindStringSubmatch(sql)
			if m == nil || m[2] == e.failOne {
				return nil, status.Error(codes.InvalidArgument, "cannot bind")
			}
			res := &duckflight.Result{}
			for _, c := range cols {
				res.Rows = append(res.Rows, []any{c[0], c[1], c[2], nil, nil, nil})
			}
			return res, nil
		case strings.HasPrefix(sql, "EXPLAIN "):
			e.calls["explain"]++
			return &duckflight.Result{}, nil
		}
		return nil, fmt.Errorf("unexpected statement %q", sql)
	}}
}

func (e *catalogEngine) catalogCalls() int {
	return e.calls["list"] + e.calls["lookup"] + e.calls["describe"]
}

type recordingSQLDrafter struct{ schema string }

func (d *recordingSQLDrafter) DraftSql(_ context.Context, _, _, schemaContext string) (*workspace.SqlDraft, error) {
	d.schema = schemaContext
	return &workspace.SqlDraft{SQL: "SELECT 1", Notes: "ok"}, nil
}

// A SQL draft describes up to 20 tables. Through the real QuerySchemaSource
// and QueryServer, the whole draft costs a fixed number of engine
// statements: the listing, one catalog lookup for the chosen tables and at
// most describeStatements statements of DESCRIBEs, then the EXPLAIN of the
// draft. (Before the batched lookup it cost 1 + 20 lookups + 20 DESCRIBEs =
// 41 catalog statements.)
func TestDraftSqlCostsAFixedNumberOfEngineStatements(t *testing.T) {
	for _, n := range []int{1, 5, 6, 20, 25, 200} {
		t.Run(fmt.Sprintf("%d tables", n), func(t *testing.T) {
			engine := newCatalogEngine(n)
			drafter := &recordingSQLDrafter{}
			svc := &workspace.AssistService{
				Workspaces: queryServer(nil).Workspaces,
				Sql:        drafter,
				Schema:     &QuerySchemaSource{Query: queryServer(engine.executor())},
			}
			if _, err := svc.DraftSql(authedCtx(), core.UserID("user-1"), "total amount", ""); err != nil {
				t.Fatalf("DraftSql: %v", err)
			}
			t.Logf("engine statements: %v", engine.calls)
			statements := (n + describeChunk(n) - 1) / describeChunk(n)
			if statements > describeStatements {
				t.Fatalf("%d statements of DESCRIBEs, want at most %d", statements, describeStatements)
			}
			if got, want := engine.catalogCalls(), 2+statements; got != want {
				t.Errorf("catalog statements = %d (%v), want %d", got, engine.calls, want)
			}
			if engine.calls["explain"] != 1 {
				t.Errorf("EXPLAIN statements = %d, want 1", engine.calls["explain"])
			}
			want := min(n, 20)
			if got := strings.Count(drafter.schema, "(id BIGINT, amount DOUBLE)"); got != want {
				t.Errorf("%d tables described in the prompt, want %d:\n%s", got, want, drafter.schema)
			}
		})
	}
}

// Describe keeps DescribeTable's fence: a ref the catalog does not list
// never reaches a DESCRIBE, and what is described is named as the catalog
// spells it.
func TestQuerySchemaSourceDescribeOnlyWhatTheCatalogLists(t *testing.T) {
	engine := newCatalogEngine(2)
	src := &QuerySchemaSource{Query: queryServer(engine.executor())}
	listed := workspace.TableRef{Namespace: "raw", Name: "t01"}
	refs := []workspace.TableRef{
		{Namespace: "dir/f", Name: "csv"},
		listed,
		{Namespace: "/var/lib/workspace/f", Name: "csv"},
		{Namespace: `ra'w`, Name: `t"00`},
	}
	got, err := src.Describe(authedCtx(), "user-1", refs)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || len(got[listed]) != 2 {
		t.Errorf("described %v, want only raw.t01", got)
	}
	if engine.calls["lookup"] != 1 || engine.calls["describe"] != 1 {
		t.Errorf("statements = %v, want one lookup and one describe", engine.calls)
	}
	// The lookup takes every ref as string literals, single quotes doubled.
	if !strings.Contains(engine.sqls[0], `('3', 'ra''w', 't"00')`) {
		t.Errorf("lookup = %q", engine.sqls[0])
	}
	describe := engine.sqls[len(engine.sqls)-1]
	if strings.Contains(describe, "csv") || strings.Contains(describe, "t00") || !strings.Contains(describe, `DESCRIBE "lake"."raw"."t01"`) {
		t.Errorf("describe = %q", describe)
	}
}

func TestQuerySchemaSourceDescribeNothingListedSendsNoDescribe(t *testing.T) {
	engine := newCatalogEngine(1)
	src := &QuerySchemaSource{Query: queryServer(engine.executor())}
	got, err := src.Describe(authedCtx(), "user-1", []workspace.TableRef{{Namespace: "dir/f", Name: "csv"}})
	if err != nil || len(got) != 0 {
		t.Fatalf("got %v, %v", got, err)
	}
	if engine.calls["describe"] != 0 {
		t.Errorf("sent a DESCRIBE though the catalog lists nothing: %q", engine.sqls)
	}
}

// One table that does not bind fails its batched statement; each table of
// that statement is then described on its own, and only the one that fails
// again is missing. The other statements are not repeated.
func TestQuerySchemaSourceDescribeFallsBackTableByTable(t *testing.T) {
	engine := newCatalogEngine(8)
	engine.failBatch = status.Error(codes.InvalidArgument, "cannot bind raw.t01")
	engine.failOne = "t01"
	src := &QuerySchemaSource{Query: queryServer(engine.executor())}
	var refs []workspace.TableRef
	for i := range 8 {
		refs = append(refs, workspace.TableRef{Namespace: "raw", Name: fmt.Sprintf("t%02d", i)})
	}
	got, err := src.Describe(authedCtx(), "user-1", refs)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 7 || got[refs[1]] != nil {
		t.Errorf("described %d tables (%v), want all but raw.t01", len(got), got)
	}
	if engine.calls["describe"] != describeStatements+2 {
		t.Errorf("describe statements = %d, want %d batches and then the failed one's 2 tables", engine.calls["describe"], describeStatements)
	}
}

// Statements one by one would fail the same way: not tried.
func TestQuerySchemaSourceDescribeNoFallbackOnUnavailable(t *testing.T) {
	engine := newCatalogEngine(2)
	engine.failBatch = status.Error(codes.Unavailable, "engine gone")
	src := &QuerySchemaSource{Query: queryServer(engine.executor())}
	refs := []workspace.TableRef{{Namespace: "raw", Name: "t00"}, {Namespace: "raw", Name: "t01"}}
	if _, err := src.Describe(authedCtx(), "user-1", refs); err == nil {
		t.Fatal("want an error")
	}
	if engine.calls["describe"] != 2 {
		t.Errorf("describe statements = %d, want only the 2 batches", engine.calls["describe"])
	}
}

// Out of time, the batch is not retried one by one.
func TestQuerySchemaSourceDescribeNoFallbackOnTimeout(t *testing.T) {
	engine := newCatalogEngine(3)
	engine.failBatch = status.Error(codes.DeadlineExceeded, "statement timeout")
	src := &QuerySchemaSource{Query: queryServer(engine.executor())}
	refs := []workspace.TableRef{{Namespace: "raw", Name: "t00"}, {Namespace: "raw", Name: "t01"}}
	if _, err := src.Describe(authedCtx(), "user-1", refs); connect.CodeOf(err) != connect.CodeDeadlineExceeded {
		t.Fatalf("err = %v, want deadline_exceeded", err)
	}
	if engine.calls["describe"] != 2 {
		t.Errorf("describe statements = %d, want only the 2 batches", engine.calls["describe"])
	}
}

// The statements of DESCRIBEs run at once: each batch waits here until all
// are in flight, which a sequential describeMany never reaches.
func TestQuerySchemaSourceDescribeRunsItsStatementsInParallel(t *testing.T) {
	engine := newCatalogEngine(20)
	var inFlight sync.WaitGroup
	inFlight.Add(describeStatements)
	all := make(chan struct{})
	go func() { inFlight.Wait(); close(all) }()
	var waitedOut atomic.Bool
	engine.batchGate = func() {
		inFlight.Done()
		select {
		case <-all:
		case <-time.After(2 * time.Second):
			waitedOut.Store(true)
		}
	}
	src := &QuerySchemaSource{Query: queryServer(engine.executor())}
	var refs []workspace.TableRef
	for i := range 20 {
		refs = append(refs, workspace.TableRef{Namespace: "raw", Name: fmt.Sprintf("t%02d", i)})
	}
	if _, err := src.Describe(authedCtx(), "user-1", refs); err != nil {
		t.Fatal(err)
	}
	if waitedOut.Load() {
		t.Fatalf("the %d statements of DESCRIBEs did not run at once", describeStatements)
	}
}

// A statement that times out loses only its own tables.
func TestQuerySchemaSourceDescribeKeepsTheStatementsThatSucceeded(t *testing.T) {
	engine := newCatalogEngine(8)
	engine.failBatch = status.Error(codes.DeadlineExceeded, "statement timeout")
	engine.failOne = "t01"
	src := &QuerySchemaSource{Query: queryServer(engine.executor())}
	var refs []workspace.TableRef
	for i := range 8 {
		refs = append(refs, workspace.TableRef{Namespace: "raw", Name: fmt.Sprintf("t%02d", i)})
	}
	got, err := src.Describe(authedCtx(), "user-1", refs)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 6 || got[refs[0]] != nil || got[refs[1]] != nil {
		t.Errorf("described %d tables (%v), want all but raw.t00 and raw.t01", len(got), got)
	}
	if engine.calls["describe"] != describeStatements {
		t.Errorf("describe statements = %d, want only the %d batches", engine.calls["describe"], describeStatements)
	}
}
