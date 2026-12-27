package server

import "testing"

func TestCreateDisabledOnlyOnExplicitFalse(t *testing.T) {
	yes, no := true, false
	for _, c := range []struct {
		enabled *bool
		want    bool
	}{{nil, false}, {&yes, false}, {&no, true}} {
		if got := createDisabled(c.enabled); got != c.want {
			t.Errorf("createDisabled(%v) = %v, want %v", c.enabled, got, c.want)
		}
	}
}
