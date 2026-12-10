//go:build duckflight_e2e

package duckflight

// Sessions against a REAL DuckFlight; see readonly_e2e_test.go for the tag and
// the other variables. Nothing else may be using the server, because its
// session counters are compared before and after.
//
//	DUCKFLIGHT_E2E_METRICS  metrics URL of the DUCKFLIGHT_E2E_NEW_RO server,
//	                        http://host:port/metrics

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// engineMetrics sums each duckflight_* series by name over its labels, so over
// the main and the read-only pool.
func engineMetrics(t *testing.T, url string) map[string]float64 {
	t.Helper()
	resp, err := http.Get(url) //nolint:gosec // the test server's address
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	m := map[string]float64{}
	for sc := bufio.NewScanner(resp.Body); sc.Scan(); {
		name, rest, _ := strings.Cut(sc.Text(), "{")
		if !strings.HasPrefix(name, "duckflight_") {
			continue
		}
		v, err := strconv.ParseFloat(rest[strings.LastIndex(rest, " ")+1:], 64)
		if err != nil {
			t.Fatal(err)
		}
		m[name] += v
	}
	return m
}

// No statement leaves a session behind. Closing one makes DuckFlight replace
// its connection, so there is one recycled connection per statement, and the
// pool is complete again afterwards.
func TestE2E_NoSessionIsLeftOpen(t *testing.T) {
	endpoint := e2eEnv(t, "DUCKFLIGHT_E2E_NEW_RO")
	rw, metrics := e2eEnv(t, "DUCKFLIGHT_E2E_RW_TOKEN"), e2eEnv(t, "DUCKFLIGHT_E2E_METRICS")
	const slow = "SELECT count(*) FROM range(100000000) a, range(100000) b WHERE a.range % 7 = b.range % 5"
	c := NewClient()
	tests := []struct {
		name     string
		sql      string
		n        int
		readOnly bool
		timeout  time.Duration
		cancel   bool
		wantErr  bool
	}{
		{name: "many queries", sql: "SELECT 1", n: 100},
		{name: "many read-only queries", sql: "SELECT 1", n: 100, readOnly: true},
		{name: "truncated", sql: "SELECT * FROM range(50000000)", n: 10},
		{name: "script", sql: "CREATE TEMP TABLE s AS SELECT 1 AS x; SELECT * FROM s", n: 10},
		{name: "error", sql: "SELECT * FROM no_such_table", n: 10, wantErr: true},
		{name: "timeout", sql: slow, n: 5, timeout: 300 * time.Millisecond, wantErr: true},
		{name: "cancelled", sql: slow, n: 5, cancel: true, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := engineMetrics(t, metrics)
			start := time.Now()
			for range tt.n {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				if tt.timeout > 0 {
					ctx, cancel = context.WithTimeout(t.Context(), tt.timeout)
				}
				if tt.cancel {
					time.AfterFunc(300*time.Millisecond, cancel)
				}
				if tt.readOnly {
					ctx = ReadOnly(ctx)
				}
				_, err := c.Execute(ctx, endpoint, rw, tt.sql, 10)
				cancel()
				if (err != nil) != tt.wantErr {
					t.Fatalf("err = %v, want error %v", err, tt.wantErr)
				}
			}
			t.Logf("%v per statement", time.Since(start)/time.Duration(tt.n))

			after := engineMetrics(t, metrics)
			if n := after["duckflight_sessions_active"]; n != 0 {
				t.Errorf("%v sessions still open", n)
			}
			if idle, size := after["duckflight_pool_connections_idle"], after["duckflight_pool_connections_max"]; idle != size {
				t.Errorf("%v of %v connections are back in the pool", idle, size)
			}
			for _, name := range []string{"duckflight_sessions_created_total", "duckflight_sessions_evicted_total", "duckflight_pool_connections_recycled_total"} {
				if got := after[name] - before[name]; got != float64(tt.n) {
					t.Errorf("%s rose by %v, want %d", name, got, tt.n)
				}
			}
		})
	}
}

// A script sees its own temporary table, setting and transaction; the next
// statement, with the same credential, sees none of them.
func TestE2E_StateStaysInItsScript(t *testing.T) {
	endpoint, rw := e2eEnv(t, "DUCKFLIGHT_E2E_NEW_RO"), e2eEnv(t, "DUCKFLIGHT_E2E_RW_TOKEN")
	c := NewClient()
	table := fmt.Sprintf("uncommitted_%d", time.Now().UnixNano())
	probe := "SELECT current_setting('search_path') LIKE '%pg_catalog%'," +
		" (SELECT count(*) FROM duckdb_tables() WHERE table_name IN ('script_tmp', '" + table + "'))"
	res, err := c.Execute(e2eCtx(t), endpoint, rw,
		"SET search_path = 'main,pg_catalog'; CREATE TEMP TABLE script_tmp AS SELECT 1 AS x; BEGIN; CREATE TABLE "+table+" (x INT); "+probe, 10)
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(res.Rows); got != "[[true 2]]" {
		t.Errorf("inside the script: %s, want [[true 2]]", got)
	}

	// As many as there can be at once, so that every connection is looked at.
	var wg sync.WaitGroup
	got := make([]string, 16)
	for i := range got {
		wg.Go(func() {
			res, err := c.Execute(e2eCtx(t), endpoint, rw, probe, 10)
			if err != nil {
				got[i] = err.Error()
				return
			}
			got[i] = fmt.Sprint(res.Rows)
		})
	}
	wg.Wait()
	if slices.ContainsFunc(got, func(s string) bool { return s != "[[false 0]]" }) {
		t.Errorf("after the script: %v, want [[false 0]] everywhere", got)
	}
}
