package workspace

import (
	"fmt"
	"strings"
)

// A display name — what the Console shows for a pipeline, transformation,
// workflow, connection or warehouse — is kept exactly as written (since
// 0.85.0), and so cannot start or end with whitespace (since 0.86.0): a name
// that differs from another only in its padding ("Finance" and "Finance ")
// would look like a duplicate, and one of spaces only would look empty. Every
// write refuses it, the API's saves and a definition file's adopt, import and
// restore alike, and the published schemas carry the rule as a pattern.
// Empty is not refused: it means the default on a create and the current
// name on an update. A stored name saved before the rule still reads; the
// next save that writes it must fix it.
//
// Whitespace is what strings.TrimSpace removes (unicode.IsSpace), and
// displayNameSpace lists exactly that set, so the Go check and the schema's
// pattern refuse the same names (TestDisplayNamePattern_MatchesRule).

// displayNameSpace is every rune unicode.IsSpace reports, as a regexp
// character class body that means the same in Go's RE2 and in ECMA-262 (the
// dialect JSON Schema names): \xHH escapes below U+0100, the runes themselves
// above it (neither dialect shares an escape for those).
const displayNameSpace = `\x09-\x0d\x20\x85\xa0` + "  -     　"

// displayNamePattern is the rule as a JSON Schema pattern: empty, or a name
// whose first and last characters are not whitespace.
const displayNamePattern = `^([^` + displayNameSpace + `]([\s\S]*[^` + displayNameSpace + `])?)?$`

// displayNameRule is the rule in words, for the schemas' descriptions.
const displayNameRule = "No spaces or other whitespace at its start or end."

// displayNameProblem is why name cannot be stored as a display name, or "".
func displayNameProblem(name string) string {
	trimmed := strings.TrimSpace(name)
	if trimmed == name {
		return ""
	}
	if trimmed == "" {
		return "a display name cannot be only spaces: write a name, or leave it empty for the default"
	}
	return fmt.Sprintf("display name %q starts or ends with a space: remove it (%q)", name, trimmed)
}

// displayNameField is the field a refused display name is reported on, in
// every kind's ValidationErrors detail.
const displayNameField = "display_name"
