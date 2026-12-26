package workspace

import (
	"context"
	"fmt"
	"strings"
)

// WorkflowFileGuard holds an agent's write of a workflow definition file
// (workflows/*.yaml in the transformations repo) to the rule that an agent
// starts no data flow (agentcall.go). The adopt pass takes such a file in at
// its next sweep, so the check is made before the commit, under the saves
// hold the adopt pass takes too. WorkflowMirror implements it.
type WorkflowFileGuard interface {
	GuardAgentWorkflowWrite(ctx context.Context, customerSlug, filePath, content string, commit func(context.Context) (RepoPutResult, error)) (RepoPutResult, error)
}

// isWorkflowFilePath is a path the workflow adopt pass reads
// (workflowTreeYAML).
func isWorkflowFilePath(repo, p string) bool {
	return repo == transformationsRepo && strings.HasPrefix(p, workflowsDir) && strings.HasSuffix(p, ".yaml")
}

// GuardAgentWorkflowWrite refuses a file that would enable a workflow: one
// not on record that does not say enabled: false (a missing enabled is
// enabled), or an edit that turns a disabled workflow on. enabled is read
// from the plain YAML decode, so a file the adopt pass refuses today (an
// unknown key) is held to the rule too, in case a release later takes it;
// a file that is not YAML at all is refused.
func (m *WorkflowMirror) GuardAgentWorkflowWrite(ctx context.Context, customerSlug, filePath, content string, commit func(context.Context) (RepoPutResult, error)) (RepoPutResult, error) {
	ctx, unlock := m.Schemas.HoldSaves(ctx)
	defer unlock()
	doc, reason := decodeDefinition(content)
	if reason != "" {
		return RepoPutResult{}, &ErrInvalidWorkflow{Field: "content", Msg: reason}
	}
	enabled, set := doc.(map[string]any)["enabled"]
	enables := !set || enabled != false
	was, tracked, err := m.workflowEnabledAt(ctx, customerSlug, filePath)
	if err != nil {
		return RepoPutResult{}, err
	}
	switch {
	case !tracked && enables:
		return RepoPutResult{}, &ErrAgentMayNotStart{Msg: msgAgentCreatesDisabledWorkflow + ": write enabled: false in the file"}
	case tracked && !was && enables:
		return RepoPutResult{}, &ErrAgentMayNotStart{Msg: msgAgentEnablesWorkflow + ": keep enabled: false in the file"}
	}
	return commit(ctx)
}

// workflowEnabledAt is whether the workflow whose file is filePath is
// enabled, and whether one is (tracked).
func (m *WorkflowMirror) workflowEnabledAt(ctx context.Context, customerSlug, filePath string) (enabled, tracked bool, err error) {
	rows, err := m.definitionRenderRows(ctx, customerSlug)
	if err != nil {
		return false, false, err
	}
	for id, row := range rows {
		if row.Path != filePath {
			continue
		}
		w, err := m.Workflows.GetWorkflow(ctx, id)
		if err != nil {
			return false, false, fmt.Errorf("get workflow: %w", err)
		}
		return w.Enabled, true, nil
	}
	return false, false, nil
}
