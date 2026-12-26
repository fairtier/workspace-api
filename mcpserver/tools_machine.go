package mcpserver

import (
	"context"
	"errors"

	"connectrpc.com/connect"

	machinev1 "github.com/fairtier/workspace-api/proto/machine/v1"
)

const machineStatusDesc = `The state of the machine the workspace runs on, read now: its backups (the nightly backup files in the workspace's bucket: how many, when the newest was taken, its size), its two nightly jobs (box-backup and iceberg-maintenance: schedule, last start, last success, whether the last run failed), what its GitOps controller Argo CD applied (each application's sync and health status, the revision it synced and its condition messages, plus root_target_revision, the workspace-gitops revision the machine is pinned to), its headroom (memory available, memory and I/O pressure stall averages in percent, root disk use), and maintenance: what the nightly iceberg-maintenance job itself reported about its newest runs (newest first, up to five: status success, partial or failed, start and end, tables visited, failed operations, files compacted in and out, snapshots expired, orphan files and bytes found and deleted with the sweep's mode — dry-run only counts them — and the tables with a problem, each with its compaction, expiry and orphan_sweep outcome and its error). A machine whose job does not report yet has no runs. attention lists what most likely needs a look; workspace_status includes the same lines. A part the workspace cannot read says why in unknown (e.g. "not permitted" on a machine whose chart does not grant the read yet); that is not a fault of the machine. Read only: there is no tool to run a backup or maintenance, restart, read logs or execute anything on the machine — those stay with the person who operates it.`

type machineStatusOut struct {
	Now          string            `json:"now"`
	Attention    []string          `json:"attention"`
	Backups      machineBackupsOut `json:"backups"`
	Jobs         []machineJobOut   `json:"jobs"`
	Applications machineAppsOut    `json:"applications"`
	Memory       machineMemoryOut  `json:"memory"`
	MemoryStall  machineStallOut   `json:"memory_stall"`
	IOStall      machineStallOut   `json:"io_stall"`
	Disk         machineDiskOut    `json:"disk"`
	Maintenance  machineMaintOut   `json:"maintenance"`
}

type machineMaintOut struct {
	Unknown string               `json:"unknown,omitempty"`
	Runs    []machineMaintRunOut `json:"runs"`
}

type machineMaintRunOut struct {
	RunID                 string                 `json:"run_id"`
	Status                string                 `json:"status"`
	StartedAt             string                 `json:"started_at"`
	CompletedAt           string                 `json:"completed_at,omitempty"`
	ReceivedAt            string                 `json:"received_at,omitempty"`
	Version               string                 `json:"version,omitempty"`
	OrphanSweepMode       string                 `json:"orphan_sweep_mode,omitempty"`
	TablesScanned         int32                  `json:"tables_scanned"`
	OperationsFailed      int32                  `json:"operations_failed"`
	TablesUnsupported     int32                  `json:"tables_unsupported"`
	FilesCompactedIn      int64                  `json:"files_compacted_in"`
	FilesCompactedOut     int64                  `json:"files_compacted_out"`
	SnapshotsExpired      int64                  `json:"snapshots_expired"`
	OrphanFilesFound      int64                  `json:"orphan_files_found"`
	OrphanBytesFound      int64                  `json:"orphan_bytes_found"`
	OrphanFilesDeleted    int64                  `json:"orphan_files_deleted"`
	OrphanFilesUnexamined int64                  `json:"orphan_files_unexamined,omitempty"`
	OrphanSweepRefused    int32                  `json:"orphan_sweep_refused,omitempty"`
	Error                 string                 `json:"error,omitempty"`
	TablesOmitted         int32                  `json:"tables_omitted,omitempty"`
	ProblemTables         []machineMaintTableOut `json:"problem_tables"`
	ProblemTablesOmitted  int32                  `json:"problem_tables_omitted,omitempty"`
}

type machineMaintTableOut struct {
	Name        string `json:"name"`
	Compaction  string `json:"compaction,omitempty"`
	Expiry      string `json:"expiry,omitempty"`
	OrphanSweep string `json:"orphan_sweep,omitempty"`
	Error       string `json:"error,omitempty"`
}

type machineBackupsOut struct {
	Unknown         string `json:"unknown,omitempty"`
	Count           int32  `json:"count"`
	NewestAt        string `json:"newest_at,omitempty"`
	NewestSizeBytes int64  `json:"newest_size_bytes,omitempty"`
	NewestFileCount int32  `json:"newest_file_count,omitempty"`
	Truncated       bool   `json:"truncated,omitempty"`
}

type machineJobOut struct {
	Name               string `json:"name"`
	Unknown            string `json:"unknown,omitempty"`
	Schedule           string `json:"schedule,omitempty"`
	Suspended          bool   `json:"suspended,omitempty"`
	LastScheduleTime   string `json:"last_schedule_time,omitempty"`
	LastSuccessfulTime string `json:"last_successful_time,omitempty"`
	ActiveRuns         int32  `json:"active_runs,omitempty"`
	LastRunFailed      bool   `json:"last_run_failed"`
}

type machineAppsOut struct {
	Unknown            string          `json:"unknown,omitempty"`
	RootTargetRevision string          `json:"root_target_revision,omitempty"`
	Applications       []machineAppOut `json:"applications"`
}

type machineAppOut struct {
	Name             string `json:"name"`
	SyncStatus       string `json:"sync_status"`
	HealthStatus     string `json:"health_status"`
	Revision         string `json:"revision,omitempty"`
	ConditionMessage string `json:"condition_message,omitempty"`
}

type machineMemoryOut struct {
	Unknown          string  `json:"unknown,omitempty"`
	TotalBytes       int64   `json:"total_bytes,omitempty"`
	AvailableBytes   int64   `json:"available_bytes,omitempty"`
	AvailablePercent float64 `json:"available_percent,omitempty"`
}

type machineStallOut struct {
	Unknown    string  `json:"unknown,omitempty"`
	SomeAvg10  float64 `json:"some_avg10"`
	SomeAvg60  float64 `json:"some_avg60"`
	SomeAvg300 float64 `json:"some_avg300"`
	FullAvg10  float64 `json:"full_avg10"`
	FullAvg60  float64 `json:"full_avg60"`
	FullAvg300 float64 `json:"full_avg300"`
}

type machineDiskOut struct {
	Unknown        string  `json:"unknown,omitempty"`
	TotalBytes     int64   `json:"total_bytes,omitempty"`
	AvailableBytes int64   `json:"available_bytes,omitempty"`
	UsedPercent    float64 `json:"used_percent,omitempty"`
}

var errNoMachineStatus = errors.New("this workspace does not report its machine's status")

func machineStatus(ctx context.Context, b Backends, _ struct{}) (machineStatusOut, error) {
	if b.Machine == nil {
		return machineStatusOut{}, errNoMachineStatus
	}
	resp, err := b.Machine.GetMachineStatus(ctx, connect.NewRequest(&machinev1.GetMachineStatusRequest{}))
	if err != nil {
		return machineStatusOut{}, err
	}
	return machineStatusFromPB(resp.Msg), nil
}

func machineStatusFromPB(m *machinev1.GetMachineStatusResponse) machineStatusOut {
	bk, apps, pr := m.GetBackups(), m.GetApplications(), m.GetPressure()
	out := machineStatusOut{
		Now:       m.GetNow(),
		Attention: append([]string{}, m.GetAttention()...),
		Backups: machineBackupsOut{
			Unknown: bk.GetUnknownReason(), Count: bk.GetCount(), NewestAt: bk.GetNewestAt(),
			NewestSizeBytes: bk.GetNewestSizeBytes(), NewestFileCount: bk.GetNewestFileCount(), Truncated: bk.GetTruncated(),
		},
		Jobs: []machineJobOut{},
		Applications: machineAppsOut{
			Unknown: apps.GetUnknownReason(), RootTargetRevision: apps.GetRootTargetRevision(), Applications: []machineAppOut{},
		},
		Memory: machineMemoryOut{
			Unknown: pr.GetMemory().GetUnknownReason(), TotalBytes: pr.GetMemory().GetTotalBytes(),
			AvailableBytes: pr.GetMemory().GetAvailableBytes(), AvailablePercent: pr.GetMemory().GetAvailablePercent(),
		},
		MemoryStall: stallFromPB(pr.GetMemoryStall()),
		IOStall:     stallFromPB(pr.GetIoStall()),
		Disk: machineDiskOut{
			Unknown: pr.GetDisk().GetUnknownReason(), TotalBytes: pr.GetDisk().GetTotalBytes(),
			AvailableBytes: pr.GetDisk().GetAvailableBytes(), UsedPercent: pr.GetDisk().GetUsedPercent(),
		},
	}
	for _, j := range m.GetJobs() {
		out.Jobs = append(out.Jobs, machineJobOut{
			Name: j.GetName(), Unknown: j.GetUnknownReason(), Schedule: j.GetSchedule(), Suspended: j.GetSuspended(),
			LastScheduleTime: j.GetLastScheduleTime(), LastSuccessfulTime: j.GetLastSuccessfulTime(),
			ActiveRuns: j.GetActiveRuns(), LastRunFailed: j.GetLastRunFailed(),
		})
	}
	out.Maintenance = maintenanceFromPB(m.GetMaintenance())
	for _, a := range apps.GetApplications() {
		// Redacted on the server already; once more here, as for every
		// message an agent reads (an older server, a message from another
		// source later).
		out.Applications.Applications = append(out.Applications.Applications, machineAppOut{
			Name: a.GetName(), SyncStatus: a.GetSyncStatus(), HealthStatus: a.GetHealthStatus(),
			Revision: a.GetRevision(), ConditionMessage: redactString(a.GetConditionMessage()),
		})
	}
	return out
}

func maintenanceFromPB(m *machinev1.MaintenanceStatus) machineMaintOut {
	out := machineMaintOut{Unknown: m.GetUnknownReason(), Runs: []machineMaintRunOut{}}
	for _, r := range m.GetRuns() {
		s := r.GetSummary()
		run := machineMaintRunOut{
			RunID: s.GetRunId(), Status: s.GetStatus(), StartedAt: s.GetStartedAt(), CompletedAt: s.GetCompletedAt(),
			ReceivedAt: r.GetReceivedAt(), Version: s.GetVersion(), OrphanSweepMode: s.GetOrphanSweepMode(),
			TablesScanned: s.GetTablesScanned(), OperationsFailed: s.GetOperationsFailed(), TablesUnsupported: s.GetTablesUnsupported(),
			FilesCompactedIn: s.GetFilesCompactedIn(), FilesCompactedOut: s.GetFilesCompactedOut(), SnapshotsExpired: s.GetSnapshotsExpired(),
			OrphanFilesFound: s.GetOrphanFilesFound(), OrphanBytesFound: s.GetOrphanBytesFound(), OrphanFilesDeleted: s.GetOrphanFilesDeleted(),
			OrphanFilesUnexamined: s.GetOrphanFilesUnexamined(), OrphanSweepRefused: s.GetOrphanSweepRefused(),
			TablesOmitted: s.GetTablesOmitted(),
			// Redacted on the server and by the job already; once more here.
			Error:                redactCutURL(redactString(s.GetErrorMessage())),
			ProblemTables:        []machineMaintTableOut{},
			ProblemTablesOmitted: r.GetProblemTablesOmitted(),
		}
		for _, t := range r.GetProblemTables() {
			run.ProblemTables = append(run.ProblemTables, machineMaintTableOut{
				Name: t.GetName(), Compaction: t.GetCompaction(), Expiry: t.GetExpiry(), OrphanSweep: t.GetOrphanSweep(),
				Error: redactCutURL(redactString(t.GetErrorMessage())),
			})
		}
		out.Runs = append(out.Runs, run)
	}
	return out
}

func stallFromPB(s *machinev1.StallStatus) machineStallOut {
	return machineStallOut{
		Unknown:   s.GetUnknownReason(),
		SomeAvg10: s.GetSomeAvg10(), SomeAvg60: s.GetSomeAvg60(), SomeAvg300: s.GetSomeAvg300(),
		FullAvg10: s.GetFullAvg10(), FullAvg60: s.GetFullAvg60(), FullAvg300: s.GetFullAvg300(),
	}
}

// machineAttention is the machine's attention lines for workspace_status:
// none when the workspace does not report its machine, or the call failed
// (workspace_status must answer about pipelines whatever the machine does).
func machineAttention(ctx context.Context, b Backends) []string {
	if b.Machine == nil {
		return nil
	}
	resp, err := b.Machine.GetMachineStatus(ctx, connect.NewRequest(&machinev1.GetMachineStatusRequest{}))
	if err != nil {
		return nil
	}
	return resp.Msg.GetAttention()
}
