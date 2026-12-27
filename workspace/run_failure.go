package workspace

import (
	"context"
	"errors"
	"regexp"
	"sync"
	"time"
)

// RunKind names what a failed run ran.
type RunKind string

const (
	RunKindPipeline       RunKind = "pipeline"
	RunKindTransformation RunKind = "transformation"
	RunKindWorkflow       RunKind = "workflow"
)

// RunFailure is one failed run, as an out-of-band alert sender gets it: the
// same event the in-app notification announces, with the fields a sender
// outside the app needs.
type RunFailure struct {
	CustomerSlug string
	Kind         RunKind
	// ID is the resource's id, Name its immutable slug, DisplayName its label.
	ID          string
	Name        string
	DisplayName string
	RunID       string
	// Error is the run's error message as the worker reported it. A sender
	// that puts it anywhere outside the workspace redacts it first
	// (AlertErrorText).
	Error string
	// FailedStep names a workflow's failed step ("Step 2 (pipeline
	// \"orders\")"); empty for the other kinds and when the report does not
	// say which step failed.
	FailedStep string
	// Link is the Console path of the resource's run history, as the
	// in-app notification's link ("/pipelines?pipeline=<id>").
	Link string
	// FailedAt is when the run ended, or when the failure was reported.
	FailedAt time.Time
}

// FailureAlerter, when set on PipelineService, TransformationService or
// WorkflowService, sends an out-of-band alert for a failed run. Optional (nil
// = no alerts). Best-effort: an error is logged by the caller, never
// propagated to the worker's run report, and the in-app notification is
// raised regardless. The services call it once per failed run, on its
// transition into failed; cmd/workspace_api puts an AlertQueue in front of
// the senders, so the call returns at once and the alert goes out off the
// request path.
//
// Two implementations exist and run side by side (FanOutAlerts): the FairTier
// API's alert relay on a hosted workspace (relay.AlertClient, which emails the
// owner and handles pipelines only), and the workspace's own failure webhook
// (AlertWebhookService), which needs nothing outside the workspace.
type FailureAlerter interface {
	AlertRunFailure(ctx context.Context, f RunFailure) error
}

// FanOutAlerts returns one FailureAlerter that hands every failure to each of
// alerters at once and waits for all of them, so the slowest sender, not their
// sum, bounds one alert. Nil entries are skipped; with none left it returns
// nil (no alerts).
func FanOutAlerts(alerters ...FailureAlerter) FailureAlerter {
	var out fanOutAlerts
	for _, a := range alerters {
		if a != nil {
			out = append(out, a)
		}
	}
	switch len(out) {
	case 0:
		return nil
	case 1:
		return out[0]
	default:
		return out
	}
}

type fanOutAlerts []FailureAlerter

func (f fanOutAlerts) AlertRunFailure(ctx context.Context, rf RunFailure) error {
	errs := make([]error, len(f))
	var wg sync.WaitGroup
	for i, a := range f {
		wg.Go(func() { errs[i] = a.AlertRunFailure(ctx, rf) })
	}
	wg.Wait()
	return errors.Join(errs...)
}

// alertErrorLen bounds the error text an alert carries outside the workspace.
const alertErrorLen = 1000

// urlUserinfoRE matches the userinfo of a URL (scheme://user:pass@host).
var urlUserinfoRE = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)[^/@\s]+@`)

// RedactURLCredentials strips the credentials of every URL in free text (an
// error message quoting a database or git URL): "scheme://user:pass@host"
// becomes "scheme://[redacted]@host".
func RedactURLCredentials(s string) string {
	return urlUserinfoRE.ReplaceAllString(s, "${1}[redacted]@")
}

// AlertErrorText is a run's error message as it may leave the workspace in an
// alert: URL credentials redacted, then the one line that names the cause
// (ErrorSummary), at most alertErrorLen runes. Redacted before the cut, so a
// cut never separates a credential from what identifies it.
func AlertErrorText(msg string) string {
	return ErrorSummary(RedactURLCredentials(msg), alertErrorLen)
}
