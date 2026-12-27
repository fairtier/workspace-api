package workspace

import (
	"regexp"
	"strings"
	"testing"
	"unicode"
)

func TestDisplayNameProblem(t *testing.T) {
	for _, ok := range []string{"", "Orders", "Orders by day", "a", "Účty  2024", "x y", "😀"} {
		if msg := displayNameProblem(ok); msg != "" {
			t.Errorf("%q: refused (%s), want it taken", ok, msg)
		}
	}
	for _, bad := range []string{" ", "   ", "\t", " Orders", "Orders ", " Orders ", "Orders\n", " Orders", "Orders　", " "} {
		if displayNameProblem(bad) == "" {
			t.Errorf("%q: taken, want it refused", bad)
		}
	}
	if msg := displayNameProblem("  "); !strings.Contains(msg, "only spaces") {
		t.Errorf("spaces only: %q", msg)
	}
	if msg := displayNameProblem("Finance "); !strings.Contains(msg, `"Finance "`) || !strings.Contains(msg, `("Finance")`) {
		t.Errorf("padded: %q, want it to name the name and the fix", msg)
	}
}

// The schemas' pattern refuses exactly what displayNameProblem refuses: for
// every rune that can be whitespace (all of unicode.IsSpace is below U+3100)
// and a few beyond, alone, before and after a name. Go's regexp stands in for
// the engines an editor uses; the pattern's class is written in the syntax
// both share (displayNameSpace).
func TestDisplayNamePattern_MatchesRule(t *testing.T) {
	re := regexp.MustCompile(displayNamePattern)
	check := func(s string) {
		t.Helper()
		if want, got := displayNameProblem(s) == "", re.MatchString(s); got != want {
			t.Errorf("%q: pattern matches %v, rule takes it %v", s, got, want)
		}
	}
	runes := []rune{0xfeff, 0x1f600, 0x10ffff}
	for r := rune(0); r < 0x3100; r++ {
		runes = append(runes, r)
	}
	spaces := 0
	for _, r := range runes {
		if unicode.IsSpace(r) {
			spaces++
		}
		c := string(r)
		check(c)
		check(c + "Orders")
		check("Orders" + c)
		check("Or" + c + "ders")
	}
	if spaces != 25 {
		t.Errorf("%d whitespace runes, want unicode.IsSpace's 25: displayNameSpace must list them all", spaces)
	}
	check("")
	check("Orders\nby day")
}

// Every kind's published schema carries the rule on display_name.
func TestDefinitionSchemas_DisplayNamePattern(t *testing.T) {
	for _, k := range DefinitionKinds {
		for _, name := range []string{" Orders", "Orders ", "  "} {
			if reason := publishedSchemaReason(t, k, "display_name: '"+name+"'\n"+minimalBody(k)); !strings.Contains(reason, "display_name") {
				t.Errorf("%s: display_name %q: schema says %q, want a display_name refusal", k, name, reason)
			}
		}
		if reason := publishedSchemaReason(t, k, "display_name: Orders\n"+minimalBody(k)); reason != "" {
			t.Errorf("%s: a plain display name refused: %q", k, reason)
		}
	}
}

func minimalBody(k DefinitionKind) string {
	switch k {
	case DefinitionPipeline:
		return "source_type: sql_database\ndataset_name: orders\nenabled: true\n"
	case DefinitionTransformation:
		return "enabled: true\n"
	default:
		return "steps:\n  - pipeline: orders\n"
	}
}

// An adopted pipeline edit is the save that must fix a display name stored
// before the rule: a file without a display_name: line keeps the row's, and
// is refused while that one is padded; a file's own padded line is the
// schema's to refuse.
func TestParseAdoptablePipeline_DisplayName(t *testing.T) {
	current := &Pipeline{ID: "p1", CustomerSlug: "acme", Name: "orders", DisplayName: "Orders ", SourceType: "sql_database", DatasetName: "orders", Enabled: true}
	body := "source_type: sql_database\ndataset_name: orders\nenabled: false\nsource_config:\n  tables: [t]\n"
	if p, reason := parseAdoptablePipeline(body, current); p != nil || !strings.Contains(reason, "display name") {
		t.Errorf("no display_name line over a padded name: %v, %q; want it refused", p, reason)
	}
	if p, reason := parseAdoptablePipeline("display_name: ' Orders'\n"+body, current); p != nil || !strings.Contains(reason, "display_name") {
		t.Errorf("a padded line: %v, %q; want it refused", p, reason)
	}
	p, reason := parseAdoptablePipeline("display_name: Orders\n"+body, current)
	if p == nil || p.DisplayName != "Orders" {
		t.Errorf("a line fixing it: %v, %q; want it taken", p, reason)
	}
}
