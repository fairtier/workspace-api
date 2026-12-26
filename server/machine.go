package server

import (
	"context"
	"errors"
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
