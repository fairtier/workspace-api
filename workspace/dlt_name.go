package workspace

import (
	"strings"

	"github.com/google/uuid"
)

// dltReservedNames are the names dlt refuses for a pipeline whatever their
// case: it validates a pipeline name as a file name on every platform
// (pathvalidate's "Universal"), so the Windows device names are out.
var dltReservedNames = func() map[string]bool {
	names := map[string]bool{"CON": true, "PRN": true, "AUX": true, "CLOCK$": true, "NUL": true}
	for _, prefix := range []string{"COM", "LPT"} {
		for _, suffix := range []string{"0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "¹", "²", "³"} {
			names[prefix+suffix] = true
		}
	}
	return names
}()

// ValidDltPipelineName reports whether dlt accepts name as a pipeline name
// (dlt's FileStorage.validate_file_name_component): not empty, no leading or
// trailing space, no control character, none of " % * . / : < > ? \ { | },
// and no Windows device name. Migration 000013 applies the same rule in SQL
// to the pipelines that existed before it.
//
// It decides only which name a pipeline that ran under its display name
// keeps; a display name itself need not pass it.
func ValidDltPipelineName(name string) bool {
	if name == "" || strings.HasPrefix(name, " ") || strings.HasSuffix(name, " ") {
		return false
	}
	for _, r := range name {
		if r < 0x20 || r == 0x7f || strings.ContainsRune(`"%*./:<>?\{|}`, r) {
			return false
		}
	}
	return !dltReservedNames[strings.ToUpper(name)]
}

// IDDltName is the dlt name of a pipeline created by workspace-api: from its
// id, so it is a valid dlt pipeline name and schema name whatever the
// pipeline is called. Postgres sets it on insert (migration 000013); the
// worker derives the same name for a file without a dlt_name whose display
// name dlt refuses.
func IDDltName(id PipelineID) string {
	u, err := uuid.Parse(string(id))
	if err != nil {
		return ""
	}
	return "pipeline_" + strings.ReplaceAll(u.String(), "-", "")
}

// importedDltName is the dlt name of a pipeline taken over from a file:
// the file's own when it has one, else the name the worker has been running
// it under (the display name when dlt accepts it, the id's otherwise; see
// dlt_pipeline_name in the worker). ok is false when the file names one dlt
// can't use.
func importedDltName(fileDltName string, p *Pipeline) (name string, ok bool) {
	if fileDltName != "" {
		return fileDltName, ValidDltPipelineName(fileDltName)
	}
	// The worker's fallback: the file's display name, else its name (the
	// stem), else the id's name ("" for a file with no id: Postgres names
	// the row after the id it mints).
	legacy := p.DisplayName
	if legacy == "" {
		legacy = p.Name
	}
	if ValidDltPipelineName(legacy) {
		return legacy, true
	}
	return IDDltName(p.ID), true
}
