package server

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/duckflight"
	queryv1 "github.com/fairtier/workspace-api/proto/query/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// slowEngine runs every statement until its context ends, as a long scan
// does, and answers the way the gRPC client does when the call's deadline
// passes. It records the deadline the statement was sent with: that is what
// travels to DuckFlight (grpc-timeout) and cancels the query there.
type slowEngine struct {
	deadlines []time.Duration
}

func (e *slowEngine) Execute(ctx context.Context, _, _, _ string, _ int) (*duckflight.Result, error) {
	if dl, ok := ctx.Deadline(); ok {
		e.deadlines = append(e.deadlines, time.Until(dl))
	}
	<-ctx.Done()
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return nil, status.Error(codes.DeadlineExceeded, "context deadline exceeded")
	}
	return nil, status.Error(codes.Canceled, "context canceled")
}

func (e *slowEngine) ProbeReadOnly(context.Context, string, string) error { return nil }

func slowQueryServer(e *slowEngine, ro *ReadOnlySessions, limit time.Duration) *QueryServer {
	ws := provisionedCustomer()
	ws.DuckFlightReadOnlyAuthToken = "ro-tok"
	return &QueryServer{
		Workspaces: &mockCustomerReader{
			getByUserID: func(context.Context, core.UserID) (*workspace.Workspace, error) { return ws, nil },
		},
		Executor:         e,
		ReadOnly:         ro,
		StatementTimeout: limit,
	}
}

// The MCP instance's own limit is the deadline every statement goes out
// with, read-only path or not, and running into it says so.
func TestStatementTimeoutBoundsEachStatement(t *testing.T) {
	for _, tc := range []struct {
		name string
		ro   *ReadOnlySessions
	}{
		{"read-only session", &ReadOnlySessions{}},
		{"read-write", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eng := &slowEngine{}
			s := slowQueryServer(eng, tc.ro, 50*time.Millisecond)
			start := time.Now()
			_, err := s.ExecuteQuery(authedCtx(), connect.NewRequest(&queryv1.ExecuteQueryRequest{Sql: "SELECT 1"}))
			if took := time.Since(start); took > 5*time.Second {
				t.Fatalf("took %v, want about 50ms", took)
			}
			if connect.CodeOf(err) != connect.CodeDeadlineExceeded {
				t.Fatalf("err = %v, want deadline_exceeded", err)
			}
			if !strings.Contains(err.Error(), "longer than the 50ms") {
				t.Errorf("err = %v, want it to name this server's limit", err)
			}
			if len(eng.deadlines) != 1 || eng.deadlines[0] > 50*time.Millisecond {
				t.Errorf("deadlines sent = %v, want one of at most 50ms", eng.deadlines)
			}
		})
	}
}

// A listing goes through the same limit: describe_table and list_tables are
// agent statements too.
func TestStatementTimeoutBoundsListings(t *testing.T) {
	eng := &slowEngine{}
	s := slowQueryServer(eng, &ReadOnlySessions{}, 50*time.Millisecond)
	_, err := s.ListTables(authedCtx(), connect.NewRequest(&queryv1.ListTablesRequest{}))
	if connect.CodeOf(err) != connect.CodeDeadlineExceeded || !strings.Contains(err.Error(), "50ms") {
		t.Fatalf("err = %v, want this server's deadline", err)
	}
}

// A caller that hangs up is not a timeout of this server's: the message is
// not the limit's.
func TestStatementTimeoutIsNotACallerCancel(t *testing.T) {
	eng := &slowEngine{}
	s := slowQueryServer(eng, &ReadOnlySessions{}, time.Minute)
	ctx, cancel := context.WithCancel(authedCtx())
	time.AfterFunc(20*time.Millisecond, cancel)
	_, err := s.ExecuteQuery(ctx, connect.NewRequest(&queryv1.ExecuteQueryRequest{Sql: "SELECT 1"}))
	if err == nil || strings.Contains(err.Error(), "longer than") {
		t.Fatalf("err = %v, want the cancellation, not the limit", err)
	}
}

// Without a limit of its own (the Console's instance) a statement keeps the
// Console's bound, and a limit above it is capped there.
func TestTimeoutDefaultsAndCap(t *testing.T) {
	for limit, want := range map[time.Duration]time.Duration{
		0:                        queryTimeout,
		-time.Second:             queryTimeout,
		30 * time.Second:         30 * time.Second,
		MaxStatementTimeout:      queryTimeout,
		MaxStatementTimeout * 10: queryTimeout,
	} {
		if got := (&QueryServer{StatementTimeout: limit}).Timeout(); got != want {
			t.Errorf("StatementTimeout %v: Timeout() = %v, want %v", limit, got, want)
		}
	}
	var sent time.Duration
	s := queryServer(&mockExecutor{execute: func(ctx context.Context, _, _, _ string, _ int) (*duckflight.Result, error) {
		dl, _ := ctx.Deadline()
		sent = time.Until(dl)
		return &duckflight.Result{}, nil
	}})
	if _, err := s.ExecuteQuery(authedCtx(), connect.NewRequest(&queryv1.ExecuteQueryRequest{Sql: "SELECT 1"})); err != nil {
		t.Fatal(err)
	}
	if sent <= 60*time.Second || sent > queryTimeout {
		t.Errorf("the Console's statement went out with %v, want the %v bound", sent, queryTimeout)
	}
}

// With a limit of its own set, an engine error is still the engine's: its
// own timeout and a SQL error that are not this server's deadline keep their
// code and message.
func TestStatementTimeoutLeavesEngineErrorsAlone(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code connect.Code
		msg  string
	}{
		{status.Error(codes.DeadlineExceeded, "query exceeded time limit"), connect.CodeDeadlineExceeded, "query exceeded time limit"},
		{status.Error(codes.InvalidArgument, "Binder Error: no such column"), connect.CodeInvalidArgument, "Binder Error"},
	} {
		s := queryServer(&mockExecutor{execute: func(context.Context, string, string, string, int) (*duckflight.Result, error) {
			return nil, tc.err
		}})
		s.StatementTimeout = time.Minute
		_, err := s.ExecuteQuery(authedCtx(), connect.NewRequest(&queryv1.ExecuteQueryRequest{Sql: "SELECT 1"}))
		if connect.CodeOf(err) != tc.code || !strings.Contains(err.Error(), tc.msg) || strings.Contains(err.Error(), "longer than") {
			t.Errorf("engine error %v came back as %v", tc.err, err)
		}
	}
	// An engine error that lands after this server's deadline, but is not a
	// timeout, is not relabelled either.
	s := queryServer(&mockExecutor{execute: func(ctx context.Context, _, _, _ string, _ int) (*duckflight.Result, error) {
		<-ctx.Done()
		return nil, status.Error(codes.InvalidArgument, "Parser Error: syntax error")
	}})
	s.StatementTimeout = 20 * time.Millisecond
	_, err := s.ExecuteQuery(authedCtx(), connect.NewRequest(&queryv1.ExecuteQueryRequest{Sql: "SELECT 1"}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("a late SQL error came back as %v", err)
	}
}
