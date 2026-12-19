package workspace

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestNormalizeRunWarnings(t *testing.T) {
	if got := normalizeRunWarnings(nil); got == nil || len(got) != 0 {
		t.Fatalf("nil in = %#v, want an empty, non-nil list", got)
	}

	in := []RunWarning{
		{Code: "paginator_fallback", Message: "single page", Params: map[string]string{"resource": "users"}},
		{Code: "", Message: "no code"},
		{Code: "Not-Snake", Message: "bad code"},
		{Code: "long_message", Message: strings.Repeat("é", maxRunWarningMessage+10)},
	}
	got := normalizeRunWarnings(in)
	if len(got) != 2 || got[0].Code != "paginator_fallback" || got[1].Code != "long_message" {
		t.Fatalf("got %+v, want the two snake_case warnings kept in order", got)
	}
	if got[0].Params["resource"] != "users" {
		t.Errorf("params = %v, want resource kept", got[0].Params)
	}
	if n := utf8.RuneCountInString(got[1].Message); n > maxRunWarningMessage+1 {
		t.Errorf("message has %d runes, want it cut near %d", n, maxRunWarningMessage)
	}

	many := make([]RunWarning, maxRunWarnings+5)
	for i := range many {
		many[i] = RunWarning{Code: "paginator_fallback"}
	}
	if got := normalizeRunWarnings(many); len(got) != maxRunWarnings {
		t.Errorf("kept %d warnings, want the cap %d", len(got), maxRunWarnings)
	}

	params := map[string]string{}
	for i := range maxRunWarningParams + 5 {
		params[strings.Repeat("k", i+1)] = "v"
	}
	if got := normalizeRunWarnings([]RunWarning{{Code: "x", Params: params}}); len(got[0].Params) != maxRunWarningParams {
		t.Errorf("kept %d params, want the cap %d", len(got[0].Params), maxRunWarningParams)
	}
}
