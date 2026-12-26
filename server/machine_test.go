package server

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"

	"github.com/fairtier/workspace-api/core"
	machinev1 "github.com/fairtier/workspace-api/proto/machine/v1"
	"github.com/fairtier/workspace-api/workspace"
)

func TestMachineServer_RequiresAPerson(t *testing.T) {
	s := &MachineServer{Service: &workspace.MachineStatusService{
		Workspaces: &workspace.StaticResolver{Workspace: workspace.Workspace{Slug: "acme", CasdoorOrg: "customer-acme"}},
	}}
	req := connect.NewRequest(&machinev1.GetMachineStatusRequest{})
	if _, err := s.GetMachineStatus(context.Background(), req); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Errorf("anonymous: %v", err)
	}
	// A subject of another organization has no workspace here.
	if _, err := s.GetMachineStatus(core.ContextWithUserID(context.Background(), "other/mallory"), req); err == nil {
		t.Error("a caller from another organization was answered")
	}
	resp, err := s.GetMachineStatus(core.ContextWithUserID(context.Background(), "customer-acme/alice"), req)
	if err != nil {
		t.Fatal(err)
	}
	// Nothing wired: every part unknown, never an error, no attention.
	m := resp.Msg
	if m.Backups.UnknownReason != "not configured" || m.Applications.UnknownReason != "not on Kubernetes" ||
		len(m.Jobs) != 2 || m.Jobs[0].UnknownReason != "not on Kubernetes" || m.Pressure.Disk.UnknownReason != "not configured" ||
		len(m.Attention) != 0 {
		t.Errorf("status = %v", m)
	}
	if _, err := time.Parse(time.RFC3339, m.Now); err != nil {
		t.Errorf("now = %q", m.Now)
	}
}

func TestMachineStatusToPB_TimesAndEmptyTimes(t *testing.T) {
	at := time.Date(2026, 12, 26, 2, 41, 0, 0, time.FixedZone("CET", 3600))
	pb := machineStatusToPB(&workspace.MachineStatus{
		Now:     at,
		Backups: workspace.BackupStatus{Count: 3, NewestAt: at, NewestSizeBytes: 9, NewestFiles: 4},
		Jobs: []workspace.JobStatus{{Name: "box-backup", CronJobState: workspace.CronJobState{
			Schedule: "41 2 * * *", LastScheduleTime: at,
		}, LastRunFailed: true}},
	})
	if pb.Now != "2026-12-26T01:41:00Z" || pb.Backups.NewestAt != "2026-12-26T01:41:00Z" || pb.Backups.NewestFileCount != 4 {
		t.Errorf("backups = %v", pb.Backups)
	}
	j := pb.Jobs[0]
	if j.LastScheduleTime != "2026-12-26T01:41:00Z" || j.LastSuccessfulTime != "" || !j.LastRunFailed {
		t.Errorf("job = %v", j)
	}
}
