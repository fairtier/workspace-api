package workspace

import (
	"fmt"
	"strings"
)

// Transformations and workflows are named as pipelines are (pipeline_name.go):
// the name (the API's "slug") is a lowercase DNS label, unique per kind per
// workspace and fixed at create, and it is the path of the resource's file in
// the box's transformations repo (transformations/<name>.yaml,
// workflows/<name>.yaml). The display name is what the Console shows and
// renames. Migration 000018 named every transformation and workflow there was
// from the stem its file was rendered at, and checks the same pattern in SQL.

// ValidResourceName reports whether name can be a transformation's or a
// workflow's name: the pipeline rule, one rule for every kind.
func ValidResourceName(name string) bool { return ValidPipelineName(name) }

// invalidNameMsg is the user-facing refusal of a name that is not a label.
func invalidNameMsg(kind, name string) string {
	return fmt.Sprintf("%q is not a valid %s name: use 1 to 63 lowercase letters, digits and '-', starting and ending with a letter or digit", name, kind)
}

// newResourceName settles a new resource's name: given, it must be a label
// (the returned message says why not); empty, it is derived from the display
// name (DerivePipelineName), or fallback when nothing usable is left, and made
// free with -2, -3 … against taken. The unique constraint still decides a
// race.
func newResourceName(given, displayName, fallback, kind string, taken func(string) bool) (string, string) {
	if given != "" {
		if !ValidResourceName(given) {
			return "", invalidNameMsg(kind, given)
		}
		return given, ""
	}
	base := DerivePipelineName(displayName)
	if base == "" {
		base = fallback
	}
	return freePipelineName(base, taken), ""
}

// nameChangeMsg refuses an update that would change a fixed name.
func nameChangeMsg(kind, current string) string {
	return fmt.Sprintf("a %s's name cannot change (it is %q): create a %s under the new name instead, or change its display name", kind, current, kind)
}

// fileStem is the name a definition file's path gives it:
// transformations/orders.yaml → orders. Only a file directly in dir is named
// by its path; a nested one (transformations/team/orders.yaml) names nothing
// and gets "", which no name is, so it is neither imported nor owned.
func fileStem(dir, filePath string) string {
	rest, ok := strings.CutPrefix(filePath, dir)
	if !ok || strings.Contains(rest, "/") {
		return ""
	}
	return strings.TrimSuffix(rest, ".yaml")
}

// nestedFileMsg refuses a definition file below the top of its directory.
func nestedFileMsg(kind, dir string) string {
	return fmt.Sprintf("a %s file must be directly in %s (%s<name>.yaml), not in a folder below it", kind, dir, dir)
}
