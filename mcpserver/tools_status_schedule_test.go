package mcpserver

import (
	"strings"
	"testing"
)

// A row stored with a schedule of a form refused since (a "*" in a list, a
// step after a single value, a "+5") is flagged while it is enabled: the
// worker does not fire it, and its next save must fix it.
func TestWorkspaceStatus_FlagsARefusedStoredSchedule(t *testing.T) {
	st := &statusBuilder{}
	noError := func() string { return "" }
	st.add(nil, "pipeline", statusItem{ID: "p1", Name: "orders", Enabled: true, Schedule: "0 0 */3 * *,1", LastRunAt: "2026-01-02T03:04:05Z"}, noError)
	st.add(nil, "workflow", statusItem{ID: "w1", Name: "nightly", Enabled: true, Schedule: "0 0 * * 7/2", LastRunStatus: runFailed}, noError)
	st.add(nil, "pipeline", statusItem{ID: "p2", Name: "paused", Enabled: false, Schedule: "+5 0 * * *"}, noError)
	st.add(nil, "pipeline", statusItem{ID: "p3", Name: "fine", Enabled: true, Schedule: "0 0 */6 * *", LastRunAt: "2026-01-02T03:04:05Z"}, noError)

	if len(st.attention) != 3 {
		t.Fatalf("attention = %q, want the two enabled refused schedules and the failed run", st.attention)
	}
	if a := st.attention[0]; !strings.HasPrefix(a, `pipeline "orders" (p1): its schedule is no longer accepted (schedule day of week field "*,1": * already means every value`) {
		t.Errorf("attention[0] = %q", a)
	}
	// A failed run and a refused schedule are both said.
	if st.attention[1] != `workflow "nightly" (w1): last run failed` || !strings.Contains(st.attention[2], `"7/2": a step follows * or a range`) {
		t.Errorf("attention = %q", st.attention[1:])
	}
}
