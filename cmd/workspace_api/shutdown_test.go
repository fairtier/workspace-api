package main

import (
	"testing"
	"time"
)

// The shutdown's steps run one after the other, so their sum must fit in
// the pod's grace with room to spare: Kubernetes kills the process when the
// grace ends, and the time it takes the process to see SIGTERM, plus a step
// that overruns its own bound, comes out of that room. This compares the
// steps with podTerminationGrace only; the chart's own value is held to the
// same 44s minimum by its render check in workspace-gitops.
func TestShutdownBudgetFitsThePodGrace(t *testing.T) {
	const headroom = 10 * time.Second
	if shutdownBudget+headroom > podTerminationGrace {
		t.Fatalf("shutdown budget %s + %s headroom exceeds the pod's grace %s: raise terminationGracePeriodSeconds in the chart (and podTerminationGrace) or shorten a step",
			shutdownBudget, headroom, podTerminationGrace)
	}
}
