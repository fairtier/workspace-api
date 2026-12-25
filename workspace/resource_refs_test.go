package workspace_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

func TestErrInUse(t *testing.T) {
	for _, tc := range []struct {
		e    workspace.ErrInUse
		want string
	}{
		{workspace.ErrInUse{Workflows: []string{"nightly"}}, "used by workflow nightly; remove it there first"},
		{workspace.ErrInUse{Workflows: []string{"a", "b"}, Transformations: []string{"marts"}}, "used by workflows a, b and transformation marts; remove it there first"},
		{workspace.ErrInUse{Transformations: []string{"x", "y"}}, "used by transformations x, y; remove it there first"},
	} {
		if got := tc.e.Error(); got != tc.want {
			t.Errorf("%+v: %q, want %q", tc.e, got, tc.want)
		}
		if err := error(&tc.e); !errors.Is(err, workspace.ErrResourceInUse) {
			t.Errorf("%+v is not ErrResourceInUse", tc.e)
		}
	}
}

// A hold carried by the context is not taken again (a save's converge runs
// the adopt pass under the save's hold), a context without one waits, and a
// context that outlived its hold takes the lock rather than run unlocked.
func TestHoldSaves(t *testing.T) {
	s := &workspace.TransformationSchemas{}
	ctx, unlock := s.HoldSaves(context.Background())

	inner, innerUnlock := s.HoldSaves(ctx) // must not deadlock
	innerUnlock()                          // and must not release the outer hold

	got := make(chan struct{})
	go func() {
		_, u := s.HoldSaves(workspace.WithoutSavesHold(inner))
		close(got)
		u()
	}()
	select {
	case <-got:
		t.Fatal("a context without the hold took the lock while it was held")
	case <-time.After(50 * time.Millisecond):
	}
	unlock()
	<-got

	// ctx's hold is released: it takes the lock for itself again.
	_, again := s.HoldSaves(ctx)
	again()
	var nilSchemas *workspace.TransformationSchemas
	_, noop := nilSchemas.HoldSaves(context.Background())
	noop()
}
