package workspace

import (
	"strings"
	"testing"
)

// What a current definition file says, per kind default: a workflow without
// enabled runs, a pipeline or transformation without it does not.
func TestCurrentFileState(t *testing.T) {
	for _, tc := range []struct {
		name            string
		content         string
		found, rendered bool
		dflt            bool
		want            DefinitionFileState
	}{
		{"never rendered", "enabled: false\n", true, false, true, FileLeavesEnabled},
		{"deleted", "", false, true, true, FileDeleted},
		{"enabled", "enabled: true\n", true, true, false, FileLeavesEnabled},
		{"disabled", "enabled: false\n", true, true, true, FileSaysDisabled},
		{"not yaml", "enabled: [\n", true, true, true, FileUnreadable},
		{"not a mapping", "- a\n", true, true, true, FileUnreadable},
		{"enabled off", "enabled: off\n", true, true, true, FileUnreadable},
		{"workflow without enabled", "schedule: x\n", true, true, true, FileLeavesEnabled},
		{"transformation without enabled", "schedule: x\n", true, true, false, FileWithoutEnabled},
		{"enabled with no value", "enabled:\n", true, true, false, FileWithoutEnabled},
	} {
		if got := currentFileState(tc.content, tc.found, tc.rendered, tc.dflt); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}

// An enabling edit of a resource whose row is on but whose file is not says
// why the file counts as off; with the row off it is the plain refusal.
func TestAgentEnablingRefusalSaysWhy(t *testing.T) {
	doc := map[string]any{"enabled": true}
	for st, want := range map[DefinitionFileState]string{
		FileUnreadable:     "this transformation counts as disabled: its current file on the default branch is unreadable (not a definition file the workspace reads, or enabled is not true or false); an agent may not enable it, a person does in the Console: keep enabled: false in the file",
		FileWithoutEnabled: "this transformation counts as disabled: its current file on the default branch has no enabled value, which a transformation reads as false; an agent may not enable it, a person does in the Console",
		FileDeleted:        "its file was deleted from the default branch",
		FileSaysDisabled:   "its file on the default branch says enabled: false",
	} {
		err := agentEnablingRefusal(doc, false, &agentView{rowEnabled: true, file: st}, "transformation", msgAgentCreatesDisabledTransformation, msgAgentEnablesTransformation)
		if err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "a disabled transformation") {
			t.Errorf("%v: err = %v", st, err)
		}
	}
	err := agentEnablingRefusal(doc, false, &agentView{file: FileUnreadable}, "transformation", msgAgentCreatesDisabledTransformation, msgAgentEnablesTransformation)
	if err == nil || err.Error() != msgAgentEnablesTransformation+msgKeepDisabled {
		t.Errorf("row off: err = %v", err)
	}
	if err := agentEnablingRefusal(doc, false, &agentView{rowEnabled: true}, "transformation", "", ""); err != nil {
		t.Errorf("enabled: err = %v", err)
	}
}
