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
type pingDriver struct{}

func (pingDriver) Open(string) (driver.Conn, error) { return pingConn{}, nil }

type pingConn struct{}

func (pingConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (pingConn) Close() error                        { return nil }
func (pingConn) Begin() (driver.Tx, error)           { return nil, errors.New("not supported") }
func (pingConn) Ping(context.Context) error          { return nil }

func init() { sql.Register("health-test-ping", pingDriver{}) }

func TestHealthCheck_SchemaVersion(t *testing.T) {
	db, err := sql.Open("health-test-ping", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, tt := range []struct {
		name   string
		schema func(context.Context) (int64, error)
		want   int64
	}{
		{name: "read", schema: func(context.Context) (int64, error) { return 30, nil }, want: 30},
		// Not reported is 0, and the plane stays healthy: the ping answered.
		{name: "unreadable", schema: func(context.Context) (int64, error) { return 0, errors.New("dirty") }},
		{name: "not wired"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := &HealthServer{DB: db, Schema: tt.schema}
			resp, err := s.Check(context.Background(), connect.NewRequest(&workspacehealthv1.CheckRequest{}))
			if err != nil {
				t.Fatal(err)
			}
			if !resp.Msg.GetHealthy() || resp.Msg.GetSchemaVersion() != tt.want {
				t.Errorf("Check() = healthy %v, schema %d; want healthy, schema %d",
					resp.Msg.GetHealthy(), resp.Msg.GetSchemaVersion(), tt.want)
			}
		})
	}
}
