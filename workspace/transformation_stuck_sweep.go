package workspace

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// DefaultTransformationRunTimeout is the worker's default wall-clock limit on
// one dbt run (dlt-worker TRANSFORMATION_RUN_TIMEOUT_SECONDS). A
// transformation run is one attempt: the worker does not retry dbt, so this
// is also the longest a run may legitimately stay "running".
const DefaultTransformationRunTimeout = 2 * time.Hour

// DefaultTransformationStuckRunTimeout is how long a transformation run may
// sit in "running" before the sweep marks it failed, when nothing says
// otherwise: the worker's default limit plus StuckRunGrace — 3h.
const DefaultTransformationStuckRunTimeout = DefaultTransformationRunTimeout + StuckRunGrace

// TransformationWorkerRunLimits expresses the worker's transformation limit as
// WorkerRunLimits, so StuckRunTimeoutFor derives the sweep's timeout the same
// way for both kinds of run: one attempt, no retries. timeout <= 0 means the
// worker enforces none (TRANSFORMATION_RUN_TIMEOUT_SECONDS=0).
func TransformationWorkerRunLimits(timeout time.Duration) WorkerRunLimits {
	return WorkerRunLimits{AttemptTimeout: timeout}
}

// errTransformationStuck is the error recorded on a run the sweep failed,
// and with it the body of the failure notification.
const errTransformationStuck = "the worker never reported a result; it was interrupted or lost contact. " +
	"The run was marked failed after %s in the running state."

// StuckRunCancelledMessage is the error the pipeline and transformation
// stuck-run sweeps record on a run they end "cancelled" rather than failed:
// a run whose workflow step the workflow sweep cancelled for an unheeded
// cancel (cancel_requested_at), and which then never reported an outcome.
// Nobody announces it.
const StuckRunCancelledMessage = "cancelled: its workflow run was cancelled, and the worker neither stopped it nor reported a result before the stuck-run timeout"

// readableDuration renders a sweep timeout for people: "3 hours", not
// "3h0m0s".
func readableDuration(d time.Duration) string {
	switch {
	case d == time.Hour:
		return "1 hour"
	case d > 0 && d%time.Hour == 0:
		return fmt.Sprintf("%d hours", d/time.Hour)
	default:
		return d.Round(time.Minute).String()
	}
}

// TransformationStuckRunSweeper fails transformation runs left in "running"
// by a worker that never reported their result — killed or restarted
// mid-run, or cut off from this API and its database while it tried. The
// pipeline sweep's twin (StuckRunSweeper): time-based, because the run
// executes in a separate process this one cannot watch, and periodic, so a
// run that goes zombie mid-uptime still heals. Like it, the sweep goes
// through its service, so each failed run raises the notification and the
// alerts a failed report would, once per run.
//
// It is the backstop, not the only path. A worker that restarts fails its
// orphans at startup and reports them (notifying through
// ReportTransformationRun), and a live worker whose run table is this
// database also fails rows older than two hours on its own hourly pass, in
// plain SQL and without a notification. This sweep covers a worker that is
// gone or cannot reach the database, and only it notifies for a row it
// finds still running.
type TransformationStuckRunSweeper struct {
	Service *TransformationService
	// Slug scopes the sweep to one workspace's transformations; empty means
	// all workspaces. A box sets its own, as for the pipeline sweep.
	Slug string
	// Timeout past the later of started_at/created_at before a "running" run
	// is failed; 0 = DefaultTransformationStuckRunTimeout. Resolve it with
	// StuckRunTimeoutFor(TransformationWorkerRunLimits(...), override).
	Timeout time.Duration
	Logger  *slog.Logger
}

// Run sweeps immediately, then on every tick until the context is cancelled.
func (s *TransformationStuckRunSweeper) Run(ctx context.Context, interval time.Duration) {
	s.Logger.InfoContext(ctx, "stuck transformation-run sweep started",
		"timeout", s.timeout(), "interval", interval)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		if err := s.SweepOnce(ctx); err != nil {
			s.Logger.ErrorContext(ctx, "stuck transformation-run sweep error", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *TransformationStuckRunSweeper) timeout() time.Duration {
	if s.Timeout > 0 {
		return s.Timeout
	}
	return DefaultTransformationStuckRunTimeout
}

// SweepOnce fails every transformation run stuck in "running" past the
// timeout. A no-op is the common case and stays silent. Like the pipeline
// sweep it gets its own root span.
func (s *TransformationStuckRunSweeper) SweepOnce(ctx context.Context) (err error) {
	ctx, span := tracer.Start(ctx, "TransformationStuckRunSweeper.SweepOnce", trace.WithAttributes(
		attrSlug.String(s.Slug),
	))
	defer func() { endSpan(span, err) }()

	n, err := s.Service.SweepStuckRuns(ctx, s.Slug, s.timeout())
	if err != nil {
		return err
	}
	span.SetAttributes(attribute.Int("workspace.transformation.runs.swept", n))
	if n > 0 {
		s.Logger.WarnContext(ctx, "ended transformation runs orphaned in 'running' past timeout",
			"count", n, "timeout", s.timeout())
	}
	return nil
}

// SweepStuckRuns fails the transformation runs that have been "running" for
// longer than olderThan, records them as any terminal run is recorded, and
// raises the usual failure notification for each. customerSlug scopes it as
// for StuckRunSweeper. It returns how many runs it failed.
//
// The sweep and the worker's own late report write the same row, and the
// report is an unconditional upsert: a run the sweep got wrong is corrected
// by the worker's result, so the timeout only has to be safe, not exact.
func (s *TransformationService) SweepStuckRuns(ctx context.Context, customerSlug string, olderThan time.Duration) (int, error) {
	msg := fmt.Sprintf(errTransformationStuck, readableDuration(olderThan))
	runs, err := s.Transformations.FailStuckTransformationRuns(ctx, customerSlug, olderThan, msg)
	if err != nil {
		return 0, fmt.Errorf("fail stuck transformation runs: %w", err)
	}
	// The runs are ended and committed: announce them even if a shutdown
	// cancels ctx now, or no later pass would find them. A cancelled one
	// (StuckRunCancelledMessage) is announced by nobody (notifyRun).
	actx := context.WithoutCancel(ctx)
	for i := range runs {
		run := &runs[i]
		transformationRunsStuck.Add(actx, 1)
		recordTransformationRun(actx, run)
		s.notifyRun(actx, run)
	}
	return len(runs), nil
}
