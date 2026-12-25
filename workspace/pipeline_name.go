package workspace

import (
	"fmt"
	"regexp"
	"strings"
	"unicode"

	"golang.org/x/text/unicode/norm"
)

// A pipeline's name (the API's "slug") is a lowercase DNS label, unique per
// workspace and fixed at create. It is the path of the pipeline's files in the
// box repo (pipelines/<name>.yaml and .credentials.age) and what files and
// the API refer to the pipeline by; DisplayName is what the Console shows and
// renames. Migration 000015 gave every pipeline that existed one, from the
// stem its file was rendered at, and checks the same pattern in SQL.

// maxPipelineNameLen is a DNS label's limit.
const maxPipelineNameLen = 63

var pipelineNameRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// ValidPipelineName reports whether name can be a pipeline's name.
func ValidPipelineName(name string) bool {
	return pipelineNameRE.MatchString(name)
}

// invalidPipelineName refuses a name that is not a lowercase DNS label.
func invalidPipelineName(name string) error {
	return &ErrInvalidSourceConfig{
		Field: "slug",
		Msg:   fmt.Sprintf("%q is not a valid pipeline name: use 1 to 63 lowercase letters, digits and '-', starting and ending with a letter or digit", name),
	}
}

// DerivePipelineName makes a name from a display name: letters lose their
// accents (Účty → ucty), a few letters with no decomposition are spelled out
// (ß → ss, ł → l), every run of anything else becomes one "-", and the result
// is cut to 63 characters. "" when nothing usable is left; the caller picks a
// fallback.
func DerivePipelineName(displayName string) string {
	var b strings.Builder
	lastDash := true // no leading dash
	for _, r := range norm.NFD.String(strings.ToLower(displayName)) {
		if unicode.Is(unicode.Mn, r) {
			continue // the accent of the letter before
		}
		if s, ok := spelledOut[r]; ok {
			b.WriteString(s)
			lastDash = false
			continue
		}
		switch {
		case r >= 'a' && r <= 'z' || r >= '0' && r <= '9':
			b.WriteRune(r)
			lastDash = false
		case !lastDash:
			b.WriteByte('-')
			lastDash = true
		}
	}
	return truncatePipelineName(strings.Trim(b.String(), "-"))
}

// spelledOut are lowercase Latin letters NFD does not split into a base
// letter and a mark.
var spelledOut = map[rune]string{
	'ß': "ss", 'ł': "l", 'đ': "d", 'ð': "d", 'ø': "o", 'æ': "ae", 'œ': "oe", 'þ': "th", 'ı': "i",
}

// truncatePipelineName cuts a slug to a label's length without leaving a
// trailing dash.
func truncatePipelineName(s string) string {
	if len(s) > maxPipelineNameLen {
		s = strings.TrimRight(s[:maxPipelineNameLen], "-")
	}
	return s
}

// freePipelineName returns base, or base-2, base-3 … when taken, each cut so
// the suffix fits in 63 characters.
func freePipelineName(base string, taken func(string) bool) string {
	if !taken(base) {
		return base
	}
	for i := 2; ; i++ {
		suffix := fmt.Sprintf("-%d", i)
		candidate := strings.TrimRight(truncateTo(base, maxPipelineNameLen-len(suffix)), "-") + suffix
		if !taken(candidate) {
			return candidate
		}
	}
}

func truncateTo(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}
