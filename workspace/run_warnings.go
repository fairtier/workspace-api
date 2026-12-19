package workspace

import "regexp"

// Bounds on what a run report may store as warnings. A worker reports a
// handful at most (one per resource that fell back to a single page); the
// bounds only keep a misbehaving reporter from filling the runs table.
const (
	maxRunWarnings       = 100
	maxRunWarningMessage = 2000
	maxRunWarningParams  = 20
	maxRunWarningParam   = 500
)

// runWarningCodeRE is the shape of a warning code: stable snake_case, so a
// client can key its own wording on it.
var runWarningCodeRE = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// normalizeRunWarnings is what a report's warnings are stored as. A warning
// whose code is not snake_case is dropped rather than failing the report: the
// run's status matters more than one malformed warning. Long messages and
// param values are cut (truncateRunes), and the list is capped. The result is never nil, so
// a run with no warnings stores and returns an empty list.
func normalizeRunWarnings(in []RunWarning) []RunWarning {
	out := make([]RunWarning, 0, min(len(in), maxRunWarnings))
	for _, w := range in {
		if len(out) == maxRunWarnings {
			break
		}
		if !runWarningCodeRE.MatchString(w.Code) {
			continue
		}
		var params map[string]string
		for _, k := range sortedKeys(w.Params) {
			if len(params) == maxRunWarningParams {
				break
			}
			if params == nil {
				params = map[string]string{}
			}
			params[truncateRunes(k, maxRunWarningParam)] = truncateRunes(w.Params[k], maxRunWarningParam)
		}
		out = append(out, RunWarning{
			Code:    w.Code,
			Message: truncateRunes(w.Message, maxRunWarningMessage),
			Params:  params,
		})
	}
	return out
}
