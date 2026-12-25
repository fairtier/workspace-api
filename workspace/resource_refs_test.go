package workspace_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/workspace"
)

func TestErrInUse(t *testing.T) {
	wf := func(slug string) workspace.Dependant {
		return workspace.Dependant{Kind: workspace.DependantWorkflow, ID: "id-" + slug, Slug: slug, DisplayName: "Workflow " + slug}
	}
	tr := func(slug string) workspace.Dependant {
		return workspace.Dependant{Kind: workspace.DependantTransformation, ID: "id-" + slug, Slug: slug, DisplayName: "Transformation " + slug}
	}
	for _, tc := range []struct {
		deps []workspace.Dependant
		want string
	}{
		{[]workspace.Dependant{wf("nightly")}, "used by workflow nightly; remove it there first"},
		{[]workspace.Dependant{wf("a"), wf("b"), tr("marts")}, "used by workflows a, b and transformation marts; remove it there first"},
		{[]workspace.Dependant{tr("x"), tr("y")}, "used by transformations x, y; remove it there first"},
	} {
		err := workspace.InUse(tc.deps)
		if err == nil || err.Error() != tc.want {
			t.Errorf("%+v: %v, want %q", tc.deps, err, tc.want)
		}
		if !errors.Is(err, workspace.ErrResourceInUse) {
			t.Errorf("%+v is not ErrResourceInUse", tc.deps)
		}
	}
	if err := workspace.InUse(nil); err != nil {
		t.Errorf("InUse(nil) = %v, want nil", err)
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
