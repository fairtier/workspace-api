package workspace

import (
	"fmt"
	"regexp"
	"strings"
	"unicode"
)

// dlt writes a dataset to <bucket>/<dataset>/<table>/, at the root of the same
// bucket that holds the workspace's own folders. A dataset named like one of
// them mixes the customer's tables with files the workspace manages.
const (
	uploadsFolder    = "uploads" // uploaded files, see filedrop.go
	backupsFolder    = "backups" // the workspace's nightly backup
	dltFolderPrefix  = "_dlt_"   // dlt's own tables and state
	datasetNameField = "dataset_name"
)

// reservedDatasetFolder returns the folder dlt would write a dataset to when
// that folder is reserved, and "" when the name is fine.
func reservedDatasetFolder(name string) string {
	folder := dltDatasetFolder(name)
	if folder == uploadsFolder || folder == backupsFolder || strings.HasPrefix(folder, dltFolderPrefix) {
		return folder
	}
	return ""
}

// validateNewDatasetName refuses a name that lands in a reserved folder. It is
// for names being chosen now: current is the name the pipeline already has, ""
// for a new pipeline. A pipeline that already loads into such a folder can
// still be saved, otherwise the user could not even pause it; they are told to
// rename it by notifyReservedDataset.
func validateNewDatasetName(name, current string) error {
	folder := reservedDatasetFolder(name)
	if folder == "" || folder == reservedDatasetFolder(current) {
		return nil
	}
	return &ErrInvalidSourceConfig{Field: datasetNameField, Msg: reservedDatasetMessage(name, folder)}
}

func reservedDatasetMessage(name, folder string) string {
	return fmt.Sprintf("the dataset name %q is reserved: its tables would be stored in the folder %q, which the workspace uses for its own files. Choose another name, for example %q",
		name, folder, "raw_"+strings.TrimPrefix(folder, "_"))
}

var (
	dltReduceAlphabet  = strings.NewReplacer("+", "x", "-", "_", "*", "x", "@", "a", "|", "l")
	dltNonAlphanumeric = regexp.MustCompile(`[^a-zA-Z\d_]+`)
	dltCaseBreak1      = regexp.MustCompile(`([^_])([A-Z][a-z]+)`)
	dltCaseBreak2      = regexp.MustCompile(`([a-z0-9])([A-Z])`)
	dltUnderscores     = regexp.MustCompile(`__+`)
)

// dltDatasetFolder is dlt's default naming convention (snake_case), which turns
// a dataset name into its folder: "Backups" and " BACKUPS " both become
// "backups", while "back-ups" becomes "back_ups". Comparing the raw name would
// miss the first two. testdata/dlt_dataset_names.json holds names with the
// folder dlt itself gives them. Left out: shortening of very long names, which
// cannot produce a reserved one.
func dltDatasetFolder(name string) string {
	s := strings.TrimFunc(name, isPythonSpace)
	s = dltNonAlphanumeric.ReplaceAllString(dltReduceAlphabet.Replace(s), "_")
	s = dltCaseBreak1.ReplaceAllString(s, "${1}_${2}")
	s = strings.ToLower(dltCaseBreak2.ReplaceAllString(s, "${1}_${2}"))
	if s != "" && s[0] >= '0' && s[0] <= '9' {
		s = "_" + s
	}
	stripped := strings.TrimRight(s, "_")
	s = stripped + strings.Repeat("x", len(s)-len(stripped))
	return dltUnderscores.ReplaceAllString(s, "_")
}

// isPythonSpace matches what Python's str.strip removes: Unicode spaces, plus
// four ASCII separators Go does not count as space.
func isPythonSpace(r rune) bool {
	return unicode.IsSpace(r) || (r >= 0x1c && r <= 0x1f)
}
