package workspace

import (
	"context"
	"log/slog"
	"time"
)

// AuditSweeper keeps the audit trail bounded and honest: it calls a row left
// pending past AuditPendingTimeout unknown (the process died or could not
// complete it), and once a day deletes what AuditRetention no longer keeps.
// It runs in this process (startBackgroundSweeps), not as a CronJob: at the
// sizes a workspace has, batched deletes by age need nothing more.
type AuditSweeper struct {
	Log       AuditLog
	Retention AuditRetention
	// PruneEvery is how often retention runs (default a day); pending rows
	// are looked at on every pass.
	PruneEvery time.Duration
	Logger     *slog.Logger
	now        func() time.Time
	lastPrune  time.Time
}

func (s *AuditSweeper) clock() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

// Run sweeps every interval until ctx ends, starting at once.
func (s *AuditSweeper) Run(ctx context.Context, interval time.Duration) {
	if s == nil || s.Log == nil || interval <= 0 {
		return
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		s.SweepOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// SweepOnce runs one pass.
func (s *AuditSweeper) SweepOnce(ctx context.Context) {
	now := s.clock()
	if n, err := s.Log.ExpirePendingAuditEvents(ctx, now.Add(-AuditPendingTimeout)); err != nil {
		s.warn(ctx, "audit sweep: expire pending events", err)
	} else if n > 0 && s.Logger != nil {
		s.Logger.WarnContext(ctx, "audit sweep: events left pending are now outcome unknown; the change may have happened", "events", n)
	}
	every := s.PruneEvery
	if every <= 0 {
		every = 24 * time.Hour
	}
	if !s.lastPrune.IsZero() && now.Sub(s.lastPrune) < every {
		return
	}
	n, err := s.Log.PruneAuditEvents(ctx, s.Retention, now)
	if err != nil {
		s.warn(ctx, "audit sweep: prune", err)
		return
	}
	s.lastPrune = now
	if n > 0 && s.Logger != nil {
		s.Logger.InfoContext(ctx, "audit sweep: pruned events past retention", "events", n,
			"days", s.Retention.Days, "access_days", s.Retention.AccessDays, "max_rows", s.Retention.MaxRows)
	}
}

func (s *AuditSweeper) warn(ctx context.Context, msg string, err error) {
	if s.Logger != nil {
		s.Logger.WarnContext(ctx, msg, "err", err)
	}
}
