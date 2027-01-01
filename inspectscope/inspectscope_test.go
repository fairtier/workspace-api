package inspectscope

import (
	"slices"
	"testing"
)

// Procedures is what clients enumerate: sorted, every entry admitted by
// Allows, and the caller's own copy.
func TestProcedures(t *testing.T) {
	ps := Procedures()
	if len(ps) == 0 || !slices.IsSorted(ps) {
		t.Fatalf("Procedures() = %v, want a non-empty sorted list", ps)
	}
	for _, p := range ps {
		if !Allows(p) {
			t.Errorf("Procedures() lists %s, which Allows refuses", p)
		}
	}
	ps[0] = "/x.v1.X/Y"
	if Allows("/x.v1.X/Y") || Procedures()[0] == "/x.v1.X/Y" {
		t.Error("changing the returned slice changed the allowlist")
	}
	if Allows("/query.v1.QueryService/ExecuteQuery") {
		t.Error("ExecuteQuery is allowed")
	}
}
