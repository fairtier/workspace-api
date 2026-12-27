package workspace_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
	"github.com/fairtier/workspace-api/workspace"
)

// syncFunc is a mirror whose converge answers err.
type syncFunc func() error

func (f syncFunc) SyncCustomer(context.Context, string, *workspace.CommitAuthor) error { return f() }

var errRepoAway = errors.New("repo away")

// SetPipelineEnabled and SetTransformationEnabled find only the caller's
// own resource, refuse an agent's enable, and put the flag back when the
// repo commit fails.
func TestSetEnabled_OwnershipAgentAndCompensation(t *testing.T) {
	ctx := context.Background()
	before := time.Now().Add(-time.Hour)
	stored := func() *mockPipelineRepo {
		return &mockPipelineRepo{getPipelineFn: func(context.Context, workspace.PipelineID) (*workspace.Pipeline, error) {
			return &workspace.Pipeline{ID: "p1", CustomerSlug: "acme", DisplayName: " Legacy ", Enabled: true, Version: 4, UpdatedAt: before}, nil
		}}
	}
	other := &mockCustomerReader{getByUserIDFn: func(context.Context, core.UserID) (*workspace.Workspace, error) {
		return &workspace.Workspace{Slug: "evil"}, nil
	}}
	pipes := func(repo *mockPipelineRepo, ws workspace.Resolver, mirror workspace.PipelineMirrorer) *workspace.PipelineService {
		return &workspace.PipelineService{Workspaces: ws, Pipelines: repo, Mirror: mirror, Schemas: &workspace.TransformationSchemas{}, Logger: slog.Default()}
	}

	t.Run("pipeline: another workspace finds nothing", func(t *testing.T) {
		repo := stored()
		if _, err := pipes(repo, other, nil).SetPipelineEnabled(ctx, "u", "p1", false, workspace.IfVersion(4)); !errors.Is(err, workspace.ErrPipelineNotFound) {
			t.Errorf("err = %v, want not found", err)
		}
		if _, written := repo.recalled("p1"); written {
			t.Error("another workspace's call wrote the row")
		}
	})
	t.Run("pipeline: a failed commit puts the flag back", func(t *testing.T) {
		repo := stored()
		_, err := pipes(repo, acmeCustomerReader(), syncFunc(func() error { return errRepoAway })).SetPipelineEnabled(ctx, "u", "p1", false, workspace.IfVersion(4))
		if !errors.Is(err, errRepoAway) {
			t.Fatalf("err = %v", err)
		}
		if got, _ := repo.recalled("p1"); !got.Enabled || !got.UpdatedAt.Equal(before) || got.DisplayName != " Legacy " {
			t.Errorf("after compensation: %+v", got)
		}
	})
	t.Run("pipeline: an agent disables, never enables", func(t *testing.T) {
		repo := stored()
		svc := pipes(repo, acmeCustomerReader(), nil)
		agent := workspace.ContextWithAgentCall(ctx)
		off, err := svc.SetPipelineEnabled(agent, "u", "p1", false, workspace.IfVersion(4))
		if err != nil || off.Enabled {
			t.Fatalf("agent's disable = %+v, %v", off, err)
		}
		var refused *workspace.ErrAgentMayNotStart
		if _, err := svc.SetPipelineEnabled(agent, "u", "p1", true, workspace.IfVersion(off.Version)); !errors.As(err, &refused) {
			t.Errorf("agent's enable: %v", err)
		}
	})

	trans := func(ws workspace.Resolver, mirror workspace.TransformationMirrorer) (*workspace.TransformationService, *mockTransformationRepo) {
		// Seeded as written, so a read sees the service's own writes.
		repo := &mockTransformationRepo{}
		repo.remember(&workspace.Transformation{ID: "t1", CustomerSlug: "acme", Enabled: true, Version: 2, UpdatedAt: before})
		return &workspace.TransformationService{Workspaces: ws, Transformations: repo, Mirror: mirror, Schemas: &workspace.TransformationSchemas{}, Logger: slog.Default()}, repo
	}
	t.Run("transformation: another workspace finds nothing", func(t *testing.T) {
		svc, _ := trans(other, nil)
		if _, err := svc.SetTransformationEnabled(ctx, "u", "t1", false, workspace.IfVersion(2)); !errors.Is(err, workspace.ErrTransformationNotFound) {
			t.Errorf("err = %v, want not found", err)
		}
	})
	t.Run("transformation: a failed commit puts the flag back", func(t *testing.T) {
		svc, repo := trans(acmeCustomerReader(), syncFunc(func() error { return errRepoAway }))
		if _, err := svc.SetTransformationEnabled(ctx, "u", "t1", false, workspace.IfVersion(2)); !errors.Is(err, errRepoAway) {
			t.Fatalf("err = %v", err)
		}
		if got, err := repo.GetTransformation(ctx, "t1"); err != nil || !got.Enabled || !got.UpdatedAt.Equal(before) {
			t.Errorf("after compensation: %+v, %v", got, err)
		}
	})
	t.Run("transformation: an agent may not enable", func(t *testing.T) {
		svc, _ := trans(acmeCustomerReader(), nil)
		var refused *workspace.ErrAgentMayNotStart
		agent := workspace.ContextWithAgentCall(ctx)
		off, err := svc.SetTransformationEnabled(agent, "u", "t1", false, workspace.IfVersion(2))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := svc.SetTransformationEnabled(agent, "u", "t1", true, workspace.IfVersion(off.Version)); !errors.As(err, &refused) {
			t.Errorf("agent's enable: %v", err)
		}
	})
}
