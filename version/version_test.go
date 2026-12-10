package version

import "testing"

func TestBinary(t *testing.T) {
	t.Cleanup(func() { release, commit = "", "" })
	for _, tc := range []struct{ release, commit, want string }{
		{"1.2.3", "abc", "1.2.3 abc"},
		{"1.2.3", "", "1.2.3"},
		{"", "abc", "abc"},
	} {
		release, commit = tc.release, tc.commit
		if got := Binary(); got != tc.want {
			t.Errorf("release %q, commit %q: got %q, want %q", tc.release, tc.commit, got, tc.want)
		}
	}
	release, commit = "", ""
	if Binary() == "" {
		t.Error("an unstamped build reports no version at all")
	}
}
