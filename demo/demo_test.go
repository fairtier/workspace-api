package demo_test

import (
	"testing"

	"github.com/fairtier/workspace-api/demo"
)

// The `full` tier was never mirrored into the demo bucket, so it could only
// fail. It is gone, and a client still asking for it gets the default tier,
// the same as any other name the server does not know.
func TestTiers_NoFullTier(t *testing.T) {
	if _, ok := demo.Tiers["full"]; ok {
		t.Fatal(`demo.Tiers has a "full" tier; it was dropped because it was never mirrored`)
	}
	if got := demo.TierOrDefault("full"); got.Name != demo.DefaultTier {
		t.Errorf(`TierOrDefault("full") = %q, want the default %q`, got.Name, demo.DefaultTier)
	}
}
