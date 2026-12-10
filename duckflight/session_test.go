package duckflight

import (
	"context"
	"slices"
	"testing"
	"time"
)

// Whatever happens to a statement, the session it opened is closed: the same
// one, on the same instance of the engine, exactly once.
func TestSessionIsClosed(t *testing.T) {
	execute := func(maxRows int) func(context.Context, string, string) error {
		return func(ctx context.Context, endpoint, sql string) error {
			_, err := NewClient().Execute(ctx, endpoint, "rw-token", sql, maxRows)
			return err
		}
	}
	probe := func(ctx context.Context, endpoint, _ string) error {
		return NewClient().ProbeReadOnly(ctx, endpoint, "rw-token")
	}
	tests := []struct {
		name     string
		sql      string
		run      func(ctx context.Context, endpoint, sql string) error
		readOnly bool
		cancel   time.Duration // cancel the request after this long
		timeout  time.Duration
		wantErr  bool
	}{
		{name: "success", sql: "SELECT 1", run: execute(10)},
		{name: "read-only", sql: "SELECT 1", run: execute(10), readOnly: true},
		{name: "read-only probe", run: probe, readOnly: true},
		{name: "truncated", sql: "MANY", run: execute(1)},
		{name: "error", sql: "FAIL", run: execute(10), wantErr: true},
		{name: "cancelled", sql: "HANG", run: execute(10), cancel: 100 * time.Millisecond, wantErr: true},
		{name: "timeout", sql: "HANG", run: execute(10), timeout: 100 * time.Millisecond, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			engine, endpoint := newFakeEngine(t, true, true)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			if tt.timeout > 0 {
				ctx, cancel = context.WithTimeout(ctx, tt.timeout)
				defer cancel()
			}
			if tt.cancel > 0 {
				time.AfterFunc(tt.cancel, cancel)
			}
			if tt.readOnly {
				ctx = ReadOnly(ctx)
			}

			start := time.Now()
			err := tt.run(ctx, endpoint, tt.sql)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, want error %v", err, tt.wantErr)
			}
			if took := time.Since(start); took >= closeSessionTimeout {
				t.Errorf("took %v: the session was waited for, not closed", took)
			}

			opened, closed := engine.sessions()
			if len(opened) != 1 || !slices.Equal(opened, closed) {
				t.Fatalf("opened %v, closed %v; want one session, closed once", opened, closed)
			}
			if opened[0].cookie == "" {
				t.Error("the session has no cookie: DuckFlight would name it by network address")
			}
			if opened[0].readOnly != tt.readOnly {
				t.Errorf("read-only = %v, want %v", opened[0].readOnly, tt.readOnly)
			}
		})
	}
}

// Two statements never share a session, so nothing one leaves behind reaches
// the other.
func TestSessionIsNotReused(t *testing.T) {
	engine, endpoint := newFakeEngine(t, true, true)
	c := NewClient()
	for range 2 {
		if _, err := c.Execute(t.Context(), endpoint, "rw-token", "SELECT 1", 10); err != nil {
			t.Fatal(err)
		}
	}
	opened, _ := engine.sessions()
	if len(opened) != 2 || opened[0] == opened[1] {
		t.Errorf("sessions = %v, want two different ones", opened)
	}
}
