// Package version reports the build-time identity of the running binary.
package version

import "runtime/debug"

// release and commit are set by the Dockerfile with -ldflags -X. The image is
// built without .git, so Go records no revision of its own there.
var (
	release string // the version of the image, e.g. "1.2.3"
	commit  string // the full VCS revision
)

// Binary returns "<release> <commit>" for a published image, or whichever of
// the two is known. Other builds return the revision `go build` recorded, or
// "dev" when there is none (e.g. `go run`, or -buildvcs=false).
//
// The customer module revision is NOT derived from this — it's supplied
// at runtime via the MODULE_REVISION env var (mounted from a ConfigMap
// updated by CI). Binary identity and module identity are decoupled.
func Binary() string {
	switch {
	case release != "" && commit != "":
		return release + " " + commit
	case release != "" || commit != "":
		return release + commit
	}
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return "dev"
	}
	for _, s := range bi.Settings {
		if s.Key == "vcs.revision" {
			return s.Value
		}
	}
	return "dev"
}
