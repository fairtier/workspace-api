package postgres

import (
	"testing"
)

// The box worker writes pipeline_runs.warnings itself, past the plane's
// normalisation, so one odd entry must not fail reading the run.
func TestParseRunWarningsIsLenient(t *testing.T) {
	raw := []byte(`[{"code":"paginator_fallback","message":"m","params":{"resource":"users","page":1,"last":true,"none":null}},` +
		`5,"text",{"code":7},{"message":"no code"},{"code":"ok","params":[1]},{"code":"fine"}]`)
	ws := parseRunWarnings("run-1", raw)
	if len(ws) != 3 {
		t.Fatalf("got %+v, want the three entries with a string code", ws)
	}
	p := ws[0].Params
	if p["resource"] != "users" || p["page"] != "1" || p["last"] != "true" || p["none"] != "" {
		t.Errorf("params = %#v, want scalars as strings", p)
	}
	if ws[1].Code != "ok" || len(ws[1].Params) != 0 || ws[2].Code != "fine" {
		t.Errorf("got %+v", ws)
	}

	for _, bad := range []string{`{"code":"x"}`, `not json`, `null`} {
		ws := parseRunWarnings("run-1", []byte(bad))
		if ws == nil || len(ws) != 0 {
			t.Errorf("parseRunWarnings(%s) = %v; want an empty list", bad, ws)
		}
	}
}
