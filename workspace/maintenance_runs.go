package workspace

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Maintenance run reports: the nightly iceberg-maintenance job sends one
// summary at the end of every run (MaintenanceReportService on the internal
// port), and the machine status shows the newest. They are the job's own
// account of what it did, so they are checked for shape and size here and
// otherwise stored as sent. Nothing else reads them, and nothing here makes
// the job do anything.

// Maintenance run statuses, as the job reports them.
const (
	MaintenanceRunSuccess = "success"
	MaintenanceRunPartial = "partial"
	MaintenanceRunFailed  = "failed"
)

// Bounds on what one report may hold.
const (
	// MaintenanceRunsKept is how many runs are kept per workspace: about three
	// months of a nightly job.
	MaintenanceRunsKept = 100
	// maintenanceMaxTables is how many tables one stored report lists; the
	// rest are counted in TablesOmitted.
	maintenanceMaxTables   = 1000
	maintenanceErrorMaxLen = 500
	// maintenanceTableErrorMaxLen is shorter: a report has up to 1000 tables.
	maintenanceTableErrorMaxLen = 200
	// maintenanceMaxClockSkew: a run "started" later than this from now is
	// a wrong clock, and would stay "the last run" for as long as it lasts.
	maintenanceMaxClockSkew  = time.Hour
	maintenanceNameMaxLen    = 300
	maintenanceKindMaxLen    = 32
	maintenanceVersionMaxLen = 64
	// MaintenanceProblemsListed is how many tables with a problem the
	// machine status lists per run.
	MaintenanceProblemsListed = 20
	// machineMaintenanceRuns is how many runs the machine status shows.
	machineMaintenanceRuns = 5
)

// ErrInvalidMaintenanceRun: a report that is not shaped like one.
var ErrInvalidMaintenanceRun = errors.New("invalid maintenance run report")

// MaintenanceRun is one run's report. The JSON names are its stored form.
type MaintenanceRun struct {
	ID          string    `json:"-"`
	Status      string    `json:"-"`
	StartedAt   time.Time `json:"-"`
	CompletedAt time.Time `json:"-"`
	ReceivedAt  time.Time `json:"-"`

	Version               string `json:"version,omitempty"`
	OrphanSweepMode       string `json:"orphan_sweep_mode,omitempty"`
	TablesScanned         int    `json:"tables_scanned"`
	OperationsFailed      int    `json:"operations_failed"`
	TablesUnsupported     int    `json:"tables_unsupported"`
	TablesOmitted         int    `json:"tables_omitted,omitempty"`
	FilesCompactedIn      int64  `json:"files_compacted_in"`
	FilesCompactedOut     int64  `json:"files_compacted_out"`
	SnapshotsExpired      int64  `json:"snapshots_expired"`
	OrphanFilesFound      int64  `json:"orphan_files_found"`
	OrphanBytesFound      int64  `json:"orphan_bytes_found"`
	OrphanFilesDeleted    int64  `json:"orphan_files_deleted"`
	OrphanFilesUnexamined int64  `json:"orphan_files_unexamined"`
	OrphanSweepRefused    int    `json:"orphan_sweep_refused"`
	ErrorMessage          string `json:"error_message,omitempty"`

	Tables []MaintenanceTable `json:"-"`
}

// MaintenanceTable is what one run did to one table.
type MaintenanceTable struct {
	Name               string `json:"name"`
	Compaction         string `json:"compaction,omitempty"`
	Expiry             string `json:"expiry,omitempty"`
	OrphanSweep        string `json:"orphan_sweep,omitempty"`
	FilesIn            int64  `json:"files_in,omitempty"`
	FilesOut           int64  `json:"files_out,omitempty"`
	BytesIn            int64  `json:"bytes_in,omitempty"`
	BytesOut           int64  `json:"bytes_out,omitempty"`
	SnapshotsExpired   int64  `json:"snapshots_expired,omitempty"`
	OrphanFiles        int64  `json:"orphan_files,omitempty"`
	OrphanBytes        int64  `json:"orphan_bytes,omitempty"`
	OrphanFilesDeleted int64  `json:"orphan_files_deleted,omitempty"`
	ErrorMessage       string `json:"error_message,omitempty"`
}

// Problem reports whether the table needs a look: an operation on it failed,
// compaction can never run on it as things stand, or the orphan sweep
// refused it. A commit lost to a concurrent write is contention, not a
// problem, and the next run retries it.
func (t MaintenanceTable) Problem() bool {
	return t.ErrorMessage != "" ||
		t.Compaction == "failed" || t.Compaction == "unsupported" ||
		t.Expiry == "failed" ||
		t.OrphanSweep == "failed" || t.OrphanSweep == "skipped"
}

// ProblemTables returns at most limit of the run's tables with a problem,
// and how many more there are.
func (r MaintenanceRun) ProblemTables(limit int) ([]MaintenanceTable, int) {
	out := []MaintenanceTable{}
	omitted := 0
	for _, t := range r.Tables {
		if !t.Problem() {
			continue
		}
		if len(out) < limit {
			out = append(out, t)
		} else {
			omitted++
		}
	}
	return out, omitted
}

// MaintenanceRunStore keeps the reports. postgres.Repository implements it.
type MaintenanceRunStore interface {
	// RecordMaintenanceRun stores a run by its id (a second report of the
	// same run replaces the first) and keeps only the newest keep runs of
	// the workspace.
	RecordMaintenanceRun(ctx context.Context, slug string, run *MaintenanceRun, keep int) error
	// ListMaintenanceRuns returns the workspace's newest runs, newest first.
	ListMaintenanceRuns(ctx context.Context, slug string, limit int) ([]MaintenanceRun, error)
}

// MaintenanceReportService takes the maintenance job's reports.
type MaintenanceReportService struct {
	Runs MaintenanceRunStore
}

// ReportMaintenanceRun checks a report and stores it under the workspace
// the caller's token is bound to.
func (s *MaintenanceReportService) ReportMaintenanceRun(ctx context.Context, slug string, run *MaintenanceRun) error {
	if err := NormalizeMaintenanceRun(run); err != nil {
		return err
	}
	return s.Runs.RecordMaintenanceRun(ctx, slug, run, MaintenanceRunsKept)
}

// NormalizeMaintenanceRun refuses a report that is not shaped like one, and
// cuts and redacts what it carries to the stored bounds.
func NormalizeMaintenanceRun(run *MaintenanceRun) error {
	if err := checkMaintenanceRun(run); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidMaintenanceRun, err)
	}
	run.Version = cutRunes(oneLine(run.Version), maintenanceVersionMaxLen)
	run.ErrorMessage = maintenanceError(run.ErrorMessage)
	if len(run.Tables) > maintenanceMaxTables {
		run.TablesOmitted += len(run.Tables) - maintenanceMaxTables
		run.Tables = run.Tables[:maintenanceMaxTables]
	}
	for i := range run.Tables {
		t := &run.Tables[i]
		if anyNegative(t.FilesIn, t.FilesOut, t.BytesIn, t.BytesOut, t.SnapshotsExpired,
			t.OrphanFiles, t.OrphanBytes, t.OrphanFilesDeleted) {
			return fmt.Errorf("%w: table %d: a count is negative", ErrInvalidMaintenanceRun, i)
		}
		t.Name = cutRunes(oneLine(t.Name), maintenanceNameMaxLen)
		t.Compaction = cutRunes(oneLine(t.Compaction), maintenanceKindMaxLen)
		t.Expiry = cutRunes(oneLine(t.Expiry), maintenanceKindMaxLen)
		t.OrphanSweep = cutRunes(oneLine(t.OrphanSweep), maintenanceKindMaxLen)
		t.ErrorMessage = cutRunes(maintenanceError(t.ErrorMessage), maintenanceTableErrorMaxLen)
	}
	return nil
}

// checkMaintenanceRun checks the run's own fields, and makes its id
// canonical.
func checkMaintenanceRun(run *MaintenanceRun) error {
	id, err := uuid.Parse(run.ID)
	if err != nil {
		return fmt.Errorf("run_id: %w", err)
	}
	run.ID = id.String()
	switch run.Status {
	case MaintenanceRunSuccess, MaintenanceRunPartial, MaintenanceRunFailed:
	default:
		return fmt.Errorf("status %q is not success, partial or failed", cutRunes(run.Status, maintenanceKindMaxLen))
	}
	if run.StartedAt.IsZero() {
		return errors.New("started_at is required")
	}
	if run.StartedAt.After(time.Now().Add(maintenanceMaxClockSkew)) {
		return errors.New("started_at is in the future")
	}
	if !run.CompletedAt.IsZero() && run.CompletedAt.Before(run.StartedAt) {
		return errors.New("completed_at is before started_at")
	}
	switch run.OrphanSweepMode {
	case "", "off", "dry-run", "delete":
	default:
		return fmt.Errorf("orphan_sweep_mode %q is not off, dry-run or delete", cutRunes(run.OrphanSweepMode, maintenanceKindMaxLen))
	}
	if anyNegative(int64(run.TablesScanned), int64(run.OperationsFailed), int64(run.TablesUnsupported), int64(run.TablesOmitted),
		run.FilesCompactedIn, run.FilesCompactedOut, run.SnapshotsExpired, run.OrphanFilesFound,
		run.OrphanBytesFound, run.OrphanFilesDeleted, run.OrphanFilesUnexamined, int64(run.OrphanSweepRefused)) {
		return errors.New("a count is negative")
	}
	return nil
}

func anyNegative(counts ...int64) bool {
	for _, n := range counts {
		if n < 0 {
			return true
		}
	}
	return false
}

// maintenanceError puts an error message on one line, removes URL
// credentials (before the cut, so that a cut cannot separate a credential
// from the "@" that marks it) and shortens it. The job scrubs its own
// credentials first; this is the second line.
func maintenanceError(s string) string {
	s = urlCredentialsRE.ReplaceAllString(oneLine(s), "${1}[redacted]@")
	return cutRunes(s, maintenanceErrorMaxLen)
}

func oneLine(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

// Orphan growth: a line when the found orphan bytes a sweep did not delete
// rose in each of the last orphanGrowthRuns runs that counted them, by at
// least orphanGrowthMinBytes and orphanGrowthMinFraction overall. What a run
// leaves is what it found less what it deleted (orphanBytesLeft): in dry-run
// that is everything it found; in delete mode only what the per-table cap
// held back or a delete missed. (Files younger than the sweep's age floor, or
// kept unexamined, are in neither count.) Found bytes alone are no backlog in delete
// mode: one night can find and delete gigabytes (a snapshot expiry releasing
// a replaced copy of a table) and leave nothing. Small steps are what every
// compaction leaves until the sweep (or its age floor) catches up; a backlog
// that keeps climbing is not.
const (
	orphanGrowthRuns        = 3
	orphanGrowthMinBytes    = 100 << 20
	orphanGrowthMinFraction = 0.10
	maintenanceListedTables = 5
)

// attention: the last run failed or finished with failed operations, or the
// orphan backlog keeps growing. No reports (a job that does not report yet)
// add nothing; the CronJob's own state still does.
func (m MaintenanceStatus) attention() []string {
	if m.UnknownReason != "" || len(m.Runs) == 0 {
		return nil
	}
	var out []string
	if line := m.Runs[0].attention(); line != "" {
		out = append(out, line)
	}
	if line := m.orphanGrowth(); line != "" {
		out = append(out, line)
	}
	return out
}

// attention is the run's own line: it failed, or it had failed operations.
func (r MaintenanceRun) attention() string {
	started := r.StartedAt.UTC().Format(time.RFC3339)
	switch r.Status {
	case MaintenanceRunFailed:
		line := fmt.Sprintf("maintenance: the last run (started %s) failed", started)
		if r.ErrorMessage != "" {
			line += ": " + cutRunes(r.ErrorMessage, 200)
		}
		return line
	case MaintenanceRunPartial:
		line := fmt.Sprintf("maintenance: the last run (started %s) had %d failed operation(s)", started, r.OperationsFailed)
		var failed []string
		for _, t := range r.Tables {
			if t.failed() {
				failed = append(failed, t.Name)
			}
		}
		if len(failed) > maintenanceListedTables {
			return line + " on " + strings.Join(failed[:maintenanceListedTables], ", ") +
				fmt.Sprintf(" and %d more table(s)", len(failed)-maintenanceListedTables)
		}
		if len(failed) > 0 {
			return line + " on " + strings.Join(failed, ", ")
		}
		return line
	}
	return ""
}

// failed: an operation on the table failed.
func (t MaintenanceTable) failed() bool {
	return t.ErrorMessage != "" || t.Compaction == "failed" || t.Expiry == "failed" || t.OrphanSweep == "failed"
}

// orphanGrowth is the line for a backlog that grew run over run.
func (m MaintenanceStatus) orphanGrowth() string {
	counted := m.orphanCountingRuns()
	if len(counted) < orphanGrowthRuns {
		return ""
	}
	// counted is newest first.
	for i := 0; i+1 < len(counted); i++ {
		if counted[i].orphanBytesLeft() <= counted[i+1].orphanBytesLeft() {
			return ""
		}
	}
	newest, oldest := counted[0].orphanBytesLeft(), counted[len(counted)-1].orphanBytesLeft()
	grew := newest - oldest
	if grew < orphanGrowthMinBytes || float64(grew) < orphanGrowthMinFraction*float64(oldest) {
		return ""
	}
	if counted[0].OrphanSweepMode == "dry-run" {
		return fmt.Sprintf("maintenance: unreferenced files in the bucket grew from %d MiB to %d MiB over the last %d runs "+
			"(the orphan sweep only counts them: it is in dry-run mode)", oldest>>20, newest>>20, len(counted))
	}
	return fmt.Sprintf("maintenance: unreferenced files the orphan sweep left in the bucket grew from %d MiB to %d MiB over the last %d runs "+
		"(it deletes them, but not as fast as they appear)", oldest>>20, newest>>20, len(counted))
}

// orphanBytesLeft is what the run's sweep found and did not delete: all it
// found in dry-run; in delete mode, per table, the share of the table's found
// bytes its undeleted files make up by count (a report carries no deleted
// bytes). Per table because the deletion cap is per table and orphan sizes
// differ between tables by orders of magnitude: one table's replaced copy,
// deleted in full, must not lend its bytes to another table's capped small
// files. A report that omits tables falls back to the run's totals.
func (r MaintenanceRun) orphanBytesLeft() int64 {
	if r.OrphanSweepMode != "delete" {
		return r.OrphanBytesFound
	}
	if r.TablesOmitted > 0 || len(r.Tables) == 0 {
		return bytesNotDeleted(r.OrphanFilesFound, r.OrphanFilesDeleted, r.OrphanBytesFound)
	}
	var left int64
	for _, t := range r.Tables {
		left += bytesNotDeleted(t.OrphanFiles, t.OrphanFilesDeleted, t.OrphanBytes)
	}
	return left
}

// bytesNotDeleted is bytes' share for the found files not deleted. More
// deleted than found is a malformed report, and counts as nothing left.
func bytesNotDeleted(found, deleted, bytes int64) int64 {
	if found <= 0 || deleted >= found {
		return 0
	}
	return int64(float64(bytes) * float64(found-deleted) / float64(found))
}

// sweepMissedATable: a table the sweep did not count (its load or its sweep
// failed), so the run's orphan bytes are low by whatever that table holds.
func (r MaintenanceRun) sweepMissedATable() bool {
	for _, t := range r.Tables {
		if t.OrphanSweep == "failed" || (t.OrphanSweep == "" && t.ErrorMessage != "") {
			return true
		}
	}
	return false
}

// orphanCountingRuns is the newest orphanGrowthRuns runs that counted
// orphans (sweep not off, run not failed), newest first. A run whose sweep
// refused a table reports that table as zero, so it is no evidence either
// way and ends the list.
func (m MaintenanceStatus) orphanCountingRuns() []MaintenanceRun {
	var counted []MaintenanceRun
	for _, r := range m.Runs {
		if r.Status == MaintenanceRunFailed || r.OrphanSweepMode == "" || r.OrphanSweepMode == "off" {
			continue
		}
		if r.OrphanSweepRefused > 0 || r.sweepMissedATable() || len(counted) == orphanGrowthRuns {
			break
		}
		counted = append(counted, r)
	}
	return counted
}
