package workspace

import (
	"encoding/json"
	"errors"
	"os"
	"testing"
)

// The expected folders come from dlt 1.33.0: its snake_case
// NamingConvention().normalize_identifier(name) for every key.
func TestDLTDatasetFolderMatchesDLT(t *testing.T) {
	raw, err := os.ReadFile("testdata/dlt_dataset_names.json")
	if err != nil {
		t.Fatal(err)
	}
	var want map[string]string
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	if len(want) == 0 {
		t.Fatal("no names in the fixture")
	}
	for name, folder := range want {
		if got := dltDatasetFolder(name); got != folder {
			t.Errorf("dltDatasetFolder(%q) = %q, dlt gives %q", name, got, folder)
		}
	}
}

func TestValidateNewDatasetName(t *testing.T) {
	tests := []struct {
		name, current string
		refused       bool
	}{
		{name: "backups", refused: true},
		{name: "Backups", refused: true},
		{name: " BACKUPS ", refused: true},
		{name: "uploads", refused: true},
		{name: "UPLOADS", refused: true},
		{name: "_dlt_loads", refused: true},
		{name: "-dlt-x", refused: true},
		{name: "__DLT_x", refused: true},
		{name: "raw"},
		{name: "dlt_x"},
		{name: "backups_raw"},
		{name: "back-ups"}, // dlt writes it to back_ups, a folder of its own
		{name: ""},         // the required-field check's job, not this one's
		// An existing pipeline keeps its name, but cannot move to another
		// reserved folder.
		{name: "backups", current: "backups"},
		{name: "Backups", current: "backups"},
		{name: "uploads", current: "backups", refused: true},
		{name: "backups", current: "raw", refused: true},
		{name: "raw", current: "backups"},
	}
	for _, tt := range tests {
		err := validateNewDatasetName(tt.name, tt.current)
		if (err != nil) != tt.refused {
			t.Errorf("validateNewDatasetName(%q, %q) = %v, want refused %v", tt.name, tt.current, err, tt.refused)
			continue
		}
		var invalid *ErrInvalidSourceConfig
		if err != nil && (!errors.As(err, &invalid) || invalid.Field != "dataset_name") {
			t.Errorf("validateNewDatasetName(%q) = %v, want a dataset_name violation", tt.name, err)
		}
	}
}
