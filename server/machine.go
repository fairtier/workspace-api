package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	machinev1 "github.com/fairtier/workspace-api/proto/machine/v1"
	"github.com/fairtier/workspace-api/workspace"
)

// MachineServer implements machine.v1.MachineService: the read-only status
// of the machine the workspace runs on (workspace.MachineStatusService).
// User-facing (JWT auth on the public mux); the MCP tool machine_status
// calls it in process.
type MachineServer struct {
	Service *workspace.MachineStatusService
}

func (s *MachineServer) GetMachineStatus(ctx context.Context, _ *connect.Request[machinev1.GetMachineStatusRequest]) (*connect.Response[machinev1.GetMachineStatusResponse], error) {
	callerID := core.UserIDFromContext(ctx)
	if callerID == "" {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("authentication required"))
	}
	st, err := s.Service.GetMachineStatus(ctx, callerID)
	if err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(machineStatusToPB(st)), nil
}

// MaintenanceReportServer implements machine.v1.MaintenanceReportService:
// the nightly maintenance job's run reports. Worker-facing: mounted on the
// internal mux only (RegisterWorkspaceInternal), where the caller is the
// maintenance job's own service token (or the worker's, which may call every
// internal procedure; cmd/workspace_api internalApps), and bound to the workspace that token is
// for (workerAuth), never to anything the request says.
type MaintenanceReportServer struct {
	Service *workspace.MaintenanceReportService
	worker  workerAuth
}

// NewMaintenanceReportServer builds the internal-mux handler.
func NewMaintenanceReportServer(svc *workspace.MaintenanceReportService) *MaintenanceReportServer {
	return &MaintenanceReportServer{Service: svc, worker: newWorkerAuth()}
}

func (s *MaintenanceReportServer) ReportMaintenanceRun(ctx context.Context, req *connect.Request[machinev1.ReportMaintenanceRunRequest]) (*connect.Response[machinev1.ReportMaintenanceRunResponse], error) {
	slug, err := s.worker.callerSlug(ctx)
	if err != nil {
		return nil, err
	}
	run, err := maintenanceRunFromPB(req.Msg)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, err)
	}
	if err := s.Service.ReportMaintenanceRun(ctx, slug, run); err != nil {
		return nil, domainError(err)
	}
	return connect.NewResponse(&machinev1.ReportMaintenanceRunResponse{}), nil
}

func maintenanceRunFromPB(m *machinev1.ReportMaintenanceRunRequest) (*workspace.MaintenanceRun, error) {
	r := m.GetRun()
	if r == nil {
		return nil, errors.New("run is required")
	}
	started, err := parseRFC3339(r.GetStartedAt())
	if err != nil {
		return nil, fmt.Errorf("started_at: %w", err)
	}
	completed, err := parseRFC3339(r.GetCompletedAt())
	if err != nil {
		return nil, fmt.Errorf("completed_at: %w", err)
	}
	run := &workspace.MaintenanceRun{
		ID:                    r.GetRunId(),
		Status:                r.GetStatus(),
		StartedAt:             started,
		CompletedAt:           completed,
		Version:               r.GetVersion(),
		OrphanSweepMode:       r.GetOrphanSweepMode(),
		TablesScanned:         int(r.GetTablesScanned()),
		OperationsFailed:      int(r.GetOperationsFailed()),
		TablesUnsupported:     int(r.GetTablesUnsupported()),
		TablesOmitted:         int(r.GetTablesOmitted()),
		FilesCompactedIn:      r.GetFilesCompactedIn(),
		FilesCompactedOut:     r.GetFilesCompactedOut(),
		SnapshotsExpired:      r.GetSnapshotsExpired(),
		OrphanFilesFound:      r.GetOrphanFilesFound(),
		OrphanBytesFound:      r.GetOrphanBytesFound(),
		OrphanFilesDeleted:    r.GetOrphanFilesDeleted(),
		OrphanFilesUnexamined: r.GetOrphanFilesUnexamined(),
		OrphanSweepRefused:    int(r.GetOrphanSweepRefused()),
		ErrorMessage:          r.GetErrorMessage(),
		Tables:                make([]workspace.MaintenanceTable, 0, len(m.GetTables())),
	}
	for _, t := range m.GetTables() {
		run.Tables = append(run.Tables, workspace.MaintenanceTable{
			Name:               t.GetName(),
			Compaction:         t.GetCompaction(),
			Expiry:             t.GetExpiry(),
			OrphanSweep:        t.GetOrphanSweep(),
			FilesIn:            t.GetFilesIn(),
			FilesOut:           t.GetFilesOut(),
			BytesIn:            t.GetBytesIn(),
			BytesOut:           t.GetBytesOut(),
			SnapshotsExpired:   t.GetSnapshotsExpired(),
			OrphanFiles:        t.GetOrphanFiles(),
			OrphanBytes:        t.GetOrphanBytes(),
			OrphanFilesDeleted: t.GetOrphanFilesDeleted(),
			ErrorMessage:       t.GetErrorMessage(),
		})
	}
	return run, nil
}

// parseRFC3339 parses an optional timestamp: "" is the zero time.
func parseRFC3339(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	return time.Parse(time.RFC3339Nano, s)
}

func maintenanceTableToPB(t workspace.MaintenanceTable) *machinev1.MaintenanceTable {
	return &machinev1.MaintenanceTable{
		Name:               t.Name,
		Compaction:         t.Compaction,
		Expiry:             t.Expiry,
		OrphanSweep:        t.OrphanSweep,
		FilesIn:            t.FilesIn,
		FilesOut:           t.FilesOut,
		BytesIn:            t.BytesIn,
		BytesOut:           t.BytesOut,
		SnapshotsExpired:   t.SnapshotsExpired,
		OrphanFiles:        t.OrphanFiles,
		OrphanBytes:        t.OrphanBytes,
		OrphanFilesDeleted: t.OrphanFilesDeleted,
		ErrorMessage:       t.ErrorMessage,
	}
}

func maintenanceStatusToPB(m workspace.MaintenanceStatus) *machinev1.MaintenanceStatus {
	out := &machinev1.MaintenanceStatus{UnknownReason: m.UnknownReason}
	for _, r := range m.Runs {
		problems, omitted := r.ProblemTables(workspace.MaintenanceProblemsListed)
		run := &machinev1.MaintenanceRun{
			Summary: &machinev1.MaintenanceRunSummary{
				RunId:                 r.ID,
				Status:                r.Status,
				StartedAt:             rfc3339OrEmpty(r.StartedAt),
				CompletedAt:           rfc3339OrEmpty(r.CompletedAt),
				Version:               r.Version,
				OrphanSweepMode:       r.OrphanSweepMode,
				TablesScanned:         int32(r.TablesScanned),
				OperationsFailed:      int32(r.OperationsFailed),
				TablesUnsupported:     int32(r.TablesUnsupported),
				FilesCompactedIn:      r.FilesCompactedIn,
				FilesCompactedOut:     r.FilesCompactedOut,
				SnapshotsExpired:      r.SnapshotsExpired,
				OrphanFilesFound:      r.OrphanFilesFound,
				OrphanBytesFound:      r.OrphanBytesFound,
				OrphanFilesDeleted:    r.OrphanFilesDeleted,
				OrphanFilesUnexamined: r.OrphanFilesUnexamined,
				OrphanSweepRefused:    int32(r.OrphanSweepRefused),
				ErrorMessage:          r.ErrorMessage,
				TablesOmitted:         int32(r.TablesOmitted),
			},
			ReceivedAt:           rfc3339OrEmpty(r.ReceivedAt),
			ProblemTablesOmitted: int32(omitted),
		}
		for _, t := range problems {
			run.ProblemTables = append(run.ProblemTables, maintenanceTableToPB(t))
		}
		out.Runs = append(out.Runs, run)
	}
	return out
}

func machineStatusToPB(st *workspace.MachineStatus) *machinev1.GetMachineStatusResponse {
	out := &machinev1.GetMachineStatusResponse{
		Now:       st.Now.UTC().Format(time.RFC3339),
		Attention: st.Attention,
		Backups: &machinev1.BackupStatus{
			UnknownReason:   st.Backups.UnknownReason,
			Count:           int32(st.Backups.Count),
			NewestAt:        rfc3339OrEmpty(st.Backups.NewestAt),
			NewestSizeBytes: st.Backups.NewestSizeBytes,
			NewestFileCount: int32(st.Backups.NewestFiles),
			Truncated:       st.Backups.Truncated,
		},
		Applications: &machinev1.ApplicationsStatus{
			UnknownReason:      st.Applications.UnknownReason,
			RootTargetRevision: st.Applications.RootTargetRevision,
		},
		Pressure: &machinev1.PressureStatus{
			Memory: &machinev1.MemoryStatus{
				UnknownReason:    st.Memory.UnknownReason,
				TotalBytes:       st.Memory.TotalBytes,
				AvailableBytes:   st.Memory.AvailableBytes,
				AvailablePercent: st.Memory.AvailablePercent,
			},
			MemoryStall: stallToPB(st.MemoryStall),
			IoStall:     stallToPB(st.IOStall),
			Disk: &machinev1.DiskStatus{
				UnknownReason:  st.Disk.UnknownReason,
				TotalBytes:     st.Disk.TotalBytes,
				AvailableBytes: st.Disk.AvailableBytes,
				UsedPercent:    st.Disk.UsedPercent,
			},
		},
		Maintenance: maintenanceStatusToPB(st.Maintenance),
	}
	for _, j := range st.Jobs {
		out.Jobs = append(out.Jobs, &machinev1.JobStatus{
			Name:               j.Name,
			UnknownReason:      j.UnknownReason,
			Schedule:           j.Schedule,
			Suspended:          j.Suspended,
			LastScheduleTime:   rfc3339OrEmpty(j.LastScheduleTime),
			LastSuccessfulTime: rfc3339OrEmpty(j.LastSuccessfulTime),
			ActiveRuns:         int32(j.ActiveRuns),
			LastRunFailed:      j.LastRunFailed,
		})
	}
	for _, a := range st.Applications.Applications {
		out.Applications.Applications = append(out.Applications.Applications, &machinev1.Application{
			Name:             a.Name,
			SyncStatus:       a.SyncStatus,
			HealthStatus:     a.HealthStatus,
			Revision:         a.Revision,
			ConditionMessage: a.ConditionMessage,
		})
	}
	return out
}

func stallToPB(s workspace.StallStatus) *machinev1.StallStatus {
	return &machinev1.StallStatus{
		UnknownReason: s.UnknownReason,
		SomeAvg10:     s.SomeAvg10,
		SomeAvg60:     s.SomeAvg60,
		SomeAvg300:    s.SomeAvg300,
		FullAvg10:     s.FullAvg10,
		FullAvg60:     s.FullAvg60,
		FullAvg300:    s.FullAvg300,
	}
}

func rfc3339OrEmpty(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}
