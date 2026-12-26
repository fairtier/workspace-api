package workspace

import (
	"strings"
	"testing"
)

// The write path starts no data flow: a file not on record (an import or a
// restore) says enabled: false, and an edit does not enable a disabled
// pipeline. Disabling, and keeping an enabled one enabled, are edits.
func TestRefuseEnabling(t *testing.T) {
	on, off := &Pipeline{Enabled: true}, &Pipeline{Enabled: false}
	for _, tc := range []struct {
		name    string
		content string
		owner   *Pipeline
		refused bool
	}{
		{"new, disabled", "enabled: false\n", nil, false},
		{"new, enabled", "enabled: true\n", nil, true},
		{"new, no enabled line", "dataset_name: raw\n", nil, true},
		{"edit enables", "enabled: true\n", off, true},
		{"edit keeps disabled", "enabled: false\n", off, false},
		{"edit disables", "enabled: false\n", on, false},
		{"edit keeps enabled", "enabled: true\n", on, false},
	} {
		if err := refuseEnabling(tc.content, tc.owner, agentView{rowEnabled: tc.owner != nil && tc.owner.Enabled}); (err != nil) != tc.refused {
			t.Errorf("%s: err = %v, refused want %v", tc.name, err, tc.refused)
		}
	}
}

// An enabled pipeline whose current file counts as disabled is refused with
// why, not as a disabled pipeline.
func TestRefuseEnablingSaysWhyTheFileDisables(t *testing.T) {
	on := &Pipeline{Enabled: true}
	err := refuseEnabling("enabled: true\n", on, agentView{rowEnabled: true, file: FileUnreadable})
	if err == nil || !strings.Contains(err.Error(), "counts as disabled: its current file on the default branch is unreadable") || strings.Contains(err.Error(), "a disabled pipeline") {
		t.Errorf("err = %v", err)
	}
	if err := refuseEnabling("enabled: true\n", on, agentView{rowEnabled: false, file: FileUnreadable}); err == nil || !strings.Contains(err.Error(), "enables a disabled pipeline") {
		t.Errorf("row off: err = %v", err)
	}
}

// A key is a plain string, as the worker's PyYAML reads it too: a !!binary
// key decodes to "enabled" here and to bytes there, which would let a file
// read as disabled by the workspace run on the worker.
func TestDefinitionKeysArePlainStrings(t *testing.T) {
	for _, tc := range []struct {
		content string
		ok      bool
	}{
		{"enabled: false\n", true},
		{"\"enabled\": false\n", true},
		{"!!str enabled: false\n", true},
		{"base: &b {schedule: x}\nmerged:\n  <<: *b\n  enabled: false\n", false},
		{"x:\n  a: &a {enabled: false}\n  b: &b {enabled: true}\n<<: [*a, *b]\n", false},
		{"a: &a 1\nb: *a\n", false},
		{"!!binary ZW5hYmxlZA==: false\n", false},
		{"source_config:\n  !!binary ZW5hYmxlZA==: false\n", false},
		{"1: false\n", false},
	} {
		_, reason := decodeDefinition(tc.content)
		if (reason == "") != tc.ok {
			t.Errorf("%q: reason %q, want ok %v", tc.content, reason, tc.ok)
		}
	}
}
