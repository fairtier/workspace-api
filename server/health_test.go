package server

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"

	"connectrpc.com/connect"

	workspacehealthv1 "github.com/fairtier/workspace-api/proto/workspace_health/v1"
)

// pingDriver is a database whose ping always answers: enough for the health
// check, which asks nothing else of DB.
// The "down" DSN is one whose ping fails.
type pingDriver struct{}

func (pingDriver) Open(dsn string) (driver.Conn, error) { return pingConn{down: dsn == "down"}, nil }

type pingConn struct{ down bool }

func (pingConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (pingConn) Close() error                        { return nil }
func (pingConn) Begin() (driver.Tx, error)           { return nil, errors.New("not supported") }

func (c pingConn) Ping(context.Context) error {
	if c.down {
		return errors.New("connection refused")
	}
	return nil
}

func init() { sql.Register("health-test-ping", pingDriver{}) }

// A database that does not answer is unhealthy, and its schema is not asked.
func TestHealthCheck_PingFails(t *testing.T) {
	db, err := sql.Open("health-test-ping", "down")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	asked := false
	s := &HealthServer{DB: db, Schema: func(context.Context) (int64, error) { asked = true; return 30, nil }}
	resp, err := s.Check(context.Background(), connect.NewRequest(&workspacehealthv1.CheckRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	if resp.Msg.GetHealthy() || resp.Msg.SchemaVersion != nil || asked {
		t.Errorf("Check() = healthy %v, schema %v, asked %v; want unhealthy, absent, not asked",
			resp.Msg.GetHealthy(), resp.Msg.SchemaVersion, asked)
	}
}

func TestHealthCheck_SchemaVersion(t *testing.T) {
	db, err := sql.Open("health-test-ping", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, tt := range []struct {
		name   string
		schema func(context.Context) (int64, error)
		want   *int64
	}{
		{name: "read", schema: func(context.Context) (int64, error) { return 30, nil }, want: ptr(int64(30))},
		// Unknown is absent, never 0, and the plane stays healthy: the ping
		// answered.
		{name: "unreadable", schema: func(context.Context) (int64, error) { return 0, errors.New("dirty") }},
		{name: "not wired"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := &HealthServer{DB: db, Schema: tt.schema}
			resp, err := s.Check(context.Background(), connect.NewRequest(&workspacehealthv1.CheckRequest{}))
			if err != nil {
				t.Fatal(err)
			}
			got := resp.Msg.SchemaVersion
			if !resp.Msg.GetHealthy() || (got == nil) != (tt.want == nil) || (got != nil && *got != *tt.want) {
				t.Errorf("Check() = healthy %v, schema %v; want healthy, schema %v",
					resp.Msg.GetHealthy(), got, tt.want)
			}
		})
	}
}

func ptr[T any](v T) *T { return &v }
