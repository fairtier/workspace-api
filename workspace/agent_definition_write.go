package workspace

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
)

// An agent's write of a workflow or transformation definition file goes to
// the default branch, and the adopt pass takes it in at its next sweep. So
// the rule that an agent starts no data flow (agentcall.go) is checked
// before the commit, under the saves hold the adopt pass takes too, against
// two states that can disagree for up to a sweep:
//
//   - the row: is there a workflow (transformation) of that name, and is it
//     enabled;
//   - the file as it is now in the repo, the one the write replaces: a
//     person's push that disables it (or deletes the file) is not taken in
//     yet, and the agent's write would otherwise undo it unseen.
//
// The resource counts as enabled only when both say so. Then a new file
// must say enabled: false, and an edit may not turn on what is off. A
// transformation file may also not change which code the transformation
// runs (repo_url, repo_ref): code reaches an engine only through a person
// (proposal.go).

// AgentFileWrite is an agent's write of a definition file, as the guards
// see it.
type AgentFileWrite struct {
	Path    string
	Content string
	// Current reads the file as it is now on the default branch, the one
	// the write replaces; found is false when there is none. It refuses a
	// write whose sha is not that file's (ErrRepoFileChanged): the commit
	// would be refused anyway, and the guard must judge the file it
	// replaces.
	Current func(ctx context.Context) (content string, found bool, err error)
	Commit  func(ctx context.Context) (RepoPutResult, error)
}

// WorkflowFileGuard holds an agent's write of workflows/*.yaml in the
// transformations repo to the rule. WorkflowMirror implements it.
type WorkflowFileGuard interface {
	GuardAgentWorkflowWrite(ctx context.Context, customerSlug string, w AgentFileWrite) (RepoPutResult, error)
}

// TransformationFileGuard holds an agent's write of transformations/*.yaml
// to the rule. TransformationMirror implements it.
type TransformationFileGuard interface {
	GuardAgentTransformationWrite(ctx context.Context, customerSlug string, w AgentFileWrite) (RepoPutResult, error)
}

// isWorkflowFilePath is a path the workflow adopt pass reads
// (workflowTreeYAML).
func isWorkflowFilePath(repo, p string) bool {
	return repo == transformationsRepo && strings.HasPrefix(p, workflowsDir) && strings.HasSuffix(p, ".yaml")
}

// isTransformationFilePath is a path the transformation adopt pass reads
// (transformationTreeYAML).
func isTransformationFilePath(repo, p string) bool {
	return repo == transformationsRepo && strings.HasPrefix(p, transformationsDir) && strings.HasSuffix(p, ".yaml")
}

// Messages of the definition-file guards. The workflow ones extend
// agentcall.go's.
const (
	msgWriteDisabled  = ": write enabled: false in the file"
	msgKeepDisabled   = ": keep enabled: false in the file"
	msgEnabledNotBool = "enabled must be true or false; YAML 1.1 words such as on, off, yes and no are text in this file, not booleans"

	msgAgentCreatesDisabledTransformation = "a transformation an agent creates starts disabled; a person enables it"
	msgAgentEnablesTransformation         = "an agent may not enable a disabled transformation; a person enables it in the Console"
	msgAgentChangesTransformationCode     = "an agent may not change which code a transformation runs (repo_url, repo_ref): a person does, in the Console; propose a change to the dbt project instead"
)

// fileEnabled reads enabled from a decoded definition file: dflt when the
// key is missing (a workflow file without it is enabled, a transformation's
// disabled), explicit when it is there. Anything but a boolean is refused.
func fileEnabled(doc map[string]any, dflt bool) (enabled, explicit bool, err error) {
	v, set := doc["enabled"]
	if !set || v == nil {
		// enabled: with no value is the default, as the schemas and the
		// adopt passes read it.
		return dflt, set, nil
	}
	b, ok := v.(bool)
	if !ok {
		return false, true, errEnabledNotBool
	}
	return b, true, nil
}

var errEnabledNotBool = errors.New(msgEnabledNotBool)

// DefinitionFileState is what a resource's definition file on the default
// branch says of whether it runs. The adopt sweep takes a push in minutes
// later, so until then the file can disable what the row still says is
// enabled; the agent rule counts a resource as enabled only when both do.
type DefinitionFileState int

const (
	// FileLeavesEnabled: the file says enabled, or the workspace never
	// rendered a file for the resource (the adopt pass does not read one it
	// did not render either), so the row decides.
	FileLeavesEnabled DefinitionFileState = iota
	// FileSaysDisabled: the file says enabled: false.
	FileSaysDisabled
	// FileDeleted: the rendered file is gone from the default branch.
	FileDeleted
	// FileUnreadable: the file is no YAML mapping, or its enabled is no
	// boolean. Another reader may take it as a disable (the worker's YAML
	// 1.1 reader takes off as false), so it counts as one.
	FileUnreadable
	// FileWithoutEnabled: the file has no enabled value, which a pipeline
	// and a transformation read as false.
	FileWithoutEnabled
)

// Disables is whether the file makes its resource count as disabled.
func (st DefinitionFileState) Disables() bool { return st != FileLeavesEnabled }

// clause says why a file that Disables does, for a refusal.
func (st DefinitionFileState) clause(kind string) string {
	switch st {
	case FileSaysDisabled:
		return "its file on the default branch says enabled: false, a change not taken in yet"
	case FileDeleted:
		return "its file was deleted from the default branch, a change not taken in yet"
	case FileUnreadable:
		return "its current file on the default branch is unreadable (not a definition file the workspace reads, or enabled is not true or false)"
	case FileWithoutEnabled:
		return "its current file on the default branch has no enabled value, which a " + kind + " reads as false"
	}
	return ""
}

// agentView is a tracked resource as the agent rule sees it: its row's
// enabled and its file's state.
type agentView struct {
	rowEnabled bool
	file       DefinitionFileState
}

func (v agentView) enabled() bool { return v.rowEnabled && !v.file.Disables() }

// enableRefusal is the message refusing an agent's edit that turns on a
// resource of kind that counts as disabled: msgEnable when its row is off,
// else why its file makes it count as off.
func (v agentView) enableRefusal(kind, msgEnable string) string {
	if !v.rowEnabled {
		return msgEnable + msgKeepDisabled
	}
	return "this " + kind + " counts as disabled: " + v.file.clause(kind) + "; an agent may not enable it, a person does in the Console" + msgKeepDisabled
}

// agentRunVerdict refuses an agent's run of a resource of kind whose row is
// enabled, given its file's state st as read with err: a failed read
// refuses too.
func agentRunVerdict(kind string, st DefinitionFileState, err error) error {
	switch {
	case err != nil:
		return fmt.Errorf("read the %s's file: %w", kind, err)
	case st.Disables():
		return &ErrAgentMayNotStart{Msg: "this " + kind + " counts as disabled: " + st.clause(kind) + "; an agent runs only what its row and its file both enable, and a person runs it in the Console"}
	}
	return nil
}

// currentFileState is what the file the write (or run) faces says. A file
// the workspace never rendered (rendered false: no render row at its path)
// is one the adopt pass does not read either: FileLeavesEnabled, the row
// decides. dflt is the kind's reading of a missing enabled (a workflow's
// true, a pipeline's and a transformation's false).
func currentFileState(content string, found, rendered, dflt bool) DefinitionFileState {
	if !rendered {
		return FileLeavesEnabled
	}
	if !found {
		return FileDeleted
	}
	doc, reason := decodeDefinition(content)
	if reason != "" {
		return FileUnreadable
	}
	m := doc.(map[string]any)
	enabled, _, err := fileEnabled(m, dflt)
	switch {
	case err != nil:
		return FileUnreadable
	case enabled:
		return FileLeavesEnabled
	case m["enabled"] == nil:
		// Missing, or enabled: with no value: the kind's default, false.
		return FileWithoutEnabled
	}
	return FileSaysDisabled
}

// agentEnablingRefusal is the rule's verdict on an agent's definition file:
// view is nil when no resource of that name exists, else the resource as it
// is now (row and current file). msgs are the kind's create and enable
// refusals. An enabled that is no boolean is errEnabledNotBool.
func agentEnablingRefusal(doc map[string]any, dflt bool, view *agentView, kind, msgCreate, msgEnable string) error {
	enabled, explicit, err := fileEnabled(doc, dflt)
	if err != nil {
		return err
	}
	switch {
	case view == nil && (!explicit || enabled):
		return &ErrAgentMayNotStart{Msg: msgCreate + msgWriteDisabled}
	case view != nil && !view.enabled() && enabled:
		return &ErrAgentMayNotStart{Msg: view.enableRefusal(kind, msgEnable)}
	}
	return nil
}

// decodeAgentFile decodes the content of an agent's definition file; a
// file that is not a YAML mapping is refused here, as the adopt pass would.
func decodeAgentFile(content string) (map[string]any, string) {
	doc, reason := decodeDefinition(content)
	if reason != "" {
		return nil, reason
	}
	return doc.(map[string]any), ""
}

// GuardAgentWorkflowWrite implements WorkflowFileGuard. enabled is read from
// the plain YAML decode, so a file the adopt pass refuses today (an unknown
// key) is held to the rule too, in case a release later takes it; a file
// that is not YAML at all is refused.
func (m *WorkflowMirror) GuardAgentWorkflowWrite(ctx context.Context, customerSlug string, w AgentFileWrite) (RepoPutResult, error) {
	ctx, unlock := m.Schemas.HoldSaves(ctx)
	defer unlock()
	doc, reason := decodeAgentFile(w.Content)
	if reason != "" {
		return RepoPutResult{}, &ErrInvalidWorkflow{Field: "content", Msg: reason}
	}
	current, found, err := w.Current(ctx)
	if err != nil {
		return RepoPutResult{}, err
	}
	wf, err := m.workflowAt(ctx, customerSlug, w.Path)
	if err != nil {
		return RepoPutResult{}, err
	}
	view, err := m.agentView(ctx, customerSlug, wf, current, found)
	if err != nil {
		return RepoPutResult{}, err
	}
	err = agentEnablingRefusal(doc, true, view, "workflow", msgAgentCreatesDisabledWorkflow, msgAgentEnablesWorkflow)
	if errors.Is(err, errEnabledNotBool) {
		return RepoPutResult{}, &ErrInvalidWorkflow{Field: "enabled", Msg: msgEnabledNotBool}
	}
	if err != nil {
		return RepoPutResult{}, err
	}
	return w.Commit(ctx)
}

// agentView is wf as the rule sees it: its row, and the file the write
// replaces (read only when the row is enabled: a disabled row decides
// alone). Nil for no workflow.
func (m *WorkflowMirror) agentView(ctx context.Context, customerSlug string, wf *Workflow, current string, found bool) (*agentView, error) {
	if wf == nil {
		return nil, nil
	}
	if !wf.Enabled {
		return &agentView{}, nil
	}
	rows, err := m.definitionRenderRows(ctx, customerSlug)
	if err != nil {
		return nil, err
	}
	_, rendered := rows[wf.ID]
	return &agentView{rowEnabled: true, file: currentFileState(current, found, rendered, true)}, nil
}

// workflowAt is the workflow whose file is filePath, by the name its path
// gives it (the path is the identity), or nil.
func (m *WorkflowMirror) workflowAt(ctx context.Context, customerSlug, filePath string) (*Workflow, error) {
	name := fileStem(workflowsDir, filePath)
	if !ValidResourceName(name) {
		return nil, nil
	}
	wf, err := m.Workflows.GetWorkflowByName(ctx, customerSlug, name)
	if errors.Is(err, ErrWorkflowNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow %s: %w", name, err)
	}
	return wf, nil
}

// GuardAgentTransformationWrite implements TransformationFileGuard: the
// workflow guard's rule, plus repo_url and repo_ref as on record (none and
// main for a new file).
func (m *TransformationMirror) GuardAgentTransformationWrite(ctx context.Context, customerSlug string, w AgentFileWrite) (RepoPutResult, error) {
	ctx, unlock := m.Schemas.HoldSaves(ctx)
	defer unlock()
	doc, reason := decodeAgentFile(w.Content)
	if reason != "" {
		return RepoPutResult{}, &ErrInvalidTransformation{Field: "content", Msg: reason}
	}
	current, found, err := w.Current(ctx)
	if err != nil {
		return RepoPutResult{}, err
	}
	t, err := m.transformationAt(ctx, customerSlug, w.Path)
	if err != nil {
		return RepoPutResult{}, err
	}
	view, err := m.agentView(ctx, customerSlug, t, current, found)
	if err != nil {
		return RepoPutResult{}, err
	}
	err = agentEnablingRefusal(doc, false, view, "transformation", msgAgentCreatesDisabledTransformation, msgAgentEnablesTransformation)
	if errors.Is(err, errEnabledNotBool) {
		return RepoPutResult{}, &ErrInvalidTransformation{Field: "enabled", Msg: msgEnabledNotBool}
	}
	if err != nil {
		return RepoPutResult{}, err
	}
	if err := sameTransformationCode(doc, t); err != nil {
		return RepoPutResult{}, err
	}
	return w.Commit(ctx)
}

// agentView is WorkflowMirror.agentView for a transformation.
func (m *TransformationMirror) agentView(ctx context.Context, customerSlug string, t *Transformation, current string, found bool) (*agentView, error) {
	if t == nil {
		return nil, nil
	}
	if !t.Enabled {
		return &agentView{}, nil
	}
	rendered := false
	if m.DefinitionRenders != nil {
		rows, err := m.DefinitionRenders.GetTransformationDefinitionRenders(ctx, customerSlug)
		if err != nil {
			return nil, fmt.Errorf("get definition renders: %w", err)
		}
		_, rendered = rows[t.ID]
	}
	return &agentView{rowEnabled: true, file: currentFileState(current, found, rendered, false)}, nil
}

// sameTransformationCode refuses a file that points the transformation at
// other code than its record does (t nil: a new one, which runs the box
// repo's main).
func sameTransformationCode(doc map[string]any, t *Transformation) error {
	wantURL, wantRef := "", "main"
	if t != nil {
		wantURL, wantRef = t.RepoURL, cmp.Or(t.RepoRef, "main")
	}
	for key, want := range map[string]string{"repo_url": wantURL, "repo_ref": wantRef} {
		v, set := doc[key]
		got := ""
		if set && v != nil {
			s, ok := v.(string)
			if !ok {
				return &ErrInvalidTransformation{Field: key, Msg: key + " must be a string"}
			}
			got = s
		}
		if key == "repo_ref" {
			got = cmp.Or(got, "main")
		}
		if got != want {
			return &ErrAgentMayNotStart{Msg: msgAgentChangesTransformationCode}
		}
	}
	return nil
}

// transformationAt is the transformation whose file is filePath, by the
// name its path gives it, or nil.
func (m *TransformationMirror) transformationAt(ctx context.Context, customerSlug, filePath string) (*Transformation, error) {
	name := fileStem(transformationsDir, filePath)
	if !ValidResourceName(name) {
		return nil, nil
	}
	t, err := m.Transformations.GetTransformationByName(ctx, customerSlug, name)
	if errors.Is(err, ErrTransformationNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get transformation %s: %w", name, err)
	}
	return t, nil
}
