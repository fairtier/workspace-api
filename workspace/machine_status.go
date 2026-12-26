package workspace

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/fairtier/workspace-api/core"
)

// Machine status: what the machine a workspace runs on says about itself —
// its backups, its two nightly jobs, what Argo CD applied, its memory, I/O
// and disk headroom, and what the maintenance job reported about its last
// runs. Read only, and only through four narrow ports: the workspace's own
// bucket (with the key the API already holds), the cluster's API (get of two
// CronJobs by name, get/list of Argo CD Applications), the host's /proc and
// root filesystem, and the maintenance reports in this API's own database
// (maintenance_runs.go). Nothing here starts, stops or
// changes anything, and nothing here can: the cluster grants are get/list
// only (docs/mcp.md § Machine status).
//
// Every part is read on its own and may be unknown on its own. A read that
// is refused (no service account token, an older chart without the grants)
// is "not permitted", never an error of the call.

// The names the machine status reads. They are the workspace-gitops chart's:
// charts/backup (CronJob box-backup), charts/iceberg-maintenance (CronJob
// iceberg-maintenance), charts/root (Application box-root).
const (
	BackupJobName      = "box-backup"
	MaintenanceJobName = "iceberg-maintenance"
	RootApplication    = "box-root"
)

// Attention thresholds.
const (
	backupMaxAge           = 36 * time.Hour
	memoryMinAvailablePct  = 10.0
	diskMaxUsedPct         = 90.0
	conditionMessageMaxLen = 300
	// machinePartTimeout bounds each part, so one slow dependency (a bucket,
	// the cluster API) does not hold up the others or the caller.
	machinePartTimeout = 8 * time.Second
)

// Errors a machine-status port returns.
var (
	// ErrMachineNotPermitted: the read was refused, or there is no
	// credential to ask with (no service account token mounted).
	ErrMachineNotPermitted = errors.New("not permitted")
	// ErrMachineNotFound: the object asked for does not exist.
	ErrMachineNotFound = errors.New("not found")
	// ErrMachineUnsupported: this platform cannot answer (not Linux, no
	// pressure stall information in the kernel).
	ErrMachineUnsupported = errors.New("not supported here")
)

// Unknown reasons that are not an error of a port.
const (
	unknownNotConfigured = "not configured"
	unknownNotKubernetes = "not on Kubernetes"
	unknownUnavailable   = "unavailable"
)

// ObjectInfo is one object of a bucket listing.
type ObjectInfo struct {
	Key          string
	Size         int64
	LastModified time.Time
}

// ObjectListing is one page of a bucket listing with a delimiter.
type ObjectListing struct {
	Objects        []ObjectInfo
	CommonPrefixes []string
	// NextToken continues the listing; empty on the last page.
	NextToken string
}

// ObjectLister lists a bucket. objstore.Client implements it.
type ObjectLister interface {
	ListObjects(ctx context.Context, cfg core.S3Config, prefix, delimiter, token string) (ObjectListing, error)
}

// CronJobState is what the cluster says about a CronJob.
type CronJobState struct {
	Schedule           string
	Suspended          bool
	LastScheduleTime   time.Time
	LastSuccessfulTime time.Time
	ActiveRuns         int
}

// ArgoApplication is what the cluster says about an Argo CD Application.
type ArgoApplication struct {
	Name           string
	TargetRevision string
	SyncStatus     string
	HealthStatus   string
	Revision       string
	// Conditions are the application's condition messages, unredacted.
	Conditions []string
}

// ClusterReader reads the machine's cluster. kube.Client implements it.
type ClusterReader interface {
	// GetCronJob reads a CronJob of the workspace's own namespace by name.
	GetCronJob(ctx context.Context, name string) (CronJobState, error)
	// ListApplications reads every Argo CD Application.
	ListApplications(ctx context.Context) ([]ArgoApplication, error)
}

// MemoryInfo is the host's memory.
type MemoryInfo struct {
	TotalBytes     int64
	AvailableBytes int64
}

// StallInfo is one resource's pressure stall information, in percent.
type StallInfo struct {
	SomeAvg10, SomeAvg60, SomeAvg300 float64
	FullAvg10, FullAvg60, FullAvg300 float64
}

// DiskInfo is a filesystem's size.
type DiskInfo struct {
	TotalBytes     int64
	AvailableBytes int64
	// UsedBytes is what is in use (total minus free, reserved blocks
	// included in free).
	UsedBytes int64
}

// HostReader reads the host. hoststat.Reader implements it.
type HostReader interface {
	Memory() (MemoryInfo, error)
	// Stall reads /proc/pressure/<resource> ("memory", "io").
	Stall(resource string) (StallInfo, error)
	// Disk reads the filesystem the root directory is on.
	Disk() (DiskInfo, error)
}

// MachineStatus is the whole answer.
type MachineStatus struct {
	Now          time.Time
	Attention    []string
	Backups      BackupStatus
	Jobs         []JobStatus
	Applications ApplicationsStatus
	Memory       MemoryStatus
	MemoryStall  StallStatus
	IOStall      StallStatus
	Disk         DiskStatus
	Maintenance  MaintenanceStatus
}

// MaintenanceStatus is the maintenance job's newest reports, newest first.
type MaintenanceStatus struct {
	UnknownReason string
	Runs          []MaintenanceRun
}

// BackupStatus summarises the machine's backups in its bucket.
type BackupStatus struct {
	UnknownReason   string
	Count           int
	NewestAt        time.Time
	NewestSizeBytes int64
	NewestFiles     int
	Truncated       bool
}

// JobStatus is one CronJob's state and whether its last run failed.
type JobStatus struct {
	Name          string
	UnknownReason string
	CronJobState
	LastRunFailed bool
}

// ApplicationsStatus is Argo CD's view of the machine.
type ApplicationsStatus struct {
	UnknownReason      string
	RootTargetRevision string
	Applications       []ApplicationStatus
}

// ApplicationStatus is one application, its conditions redacted and cut.
type ApplicationStatus struct {
	Name             string
	SyncStatus       string
	HealthStatus     string
	Revision         string
	ConditionMessage string
}

// MemoryStatus is the host's memory and the share available.
type MemoryStatus struct {
	UnknownReason string
	MemoryInfo
	AvailablePercent float64
}

// StallStatus is one resource's stall information.
type StallStatus struct {
	UnknownReason string
	StallInfo
}

// DiskStatus is the root filesystem and the share used.
type DiskStatus struct {
	UnknownReason string
	DiskInfo
	UsedPercent float64
}

// MachineStatusService answers GetMachineStatus. Any port may be nil: the
// parts it would read are then unknown.
type MachineStatusService struct {
	Workspaces Resolver
	Objects    ObjectLister
	Cluster    ClusterReader
	Host       HostReader
	// MaintenanceRuns holds the maintenance job's reports.
	MaintenanceRuns MaintenanceRunStore
	Logger          *slog.Logger
	// Now is the clock; nil is time.Now.
	Now func() time.Time
	// CacheFor is how long a read is answered again (zero is
	// machineStatusCacheFor). The status is the machine's, the same for
	// every caller, and workspace_status reads it on every call.
	CacheFor time.Duration

	// mu makes concurrent callers wait for one read instead of starting
	// their own (bucket listings, Applications pages in a 128 MiB process).
	mu         sync.Mutex
	cached     *MachineStatus
	cachedAt   time.Time
	cachedSlug string
}

// machineStatusCacheFor: nothing it reports changes faster than this
// matters (a nightly job, a backup, a sync).
const machineStatusCacheFor = 30 * time.Second

// GetMachineStatus reads every part concurrently, each bounded on its own,
// or answers the last read when it is younger than CacheFor. Its only error
// is not finding the caller's workspace.
func (s *MachineStatusService) GetMachineStatus(ctx context.Context, callerID core.UserID) (*MachineStatus, error) {
	ws, err := s.Workspaces.GetWorkspaceByUser(ctx, callerID)
	if err != nil {
		return nil, fmt.Errorf("get workspace: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cacheFor := s.CacheFor
	if cacheFor <= 0 {
		cacheFor = machineStatusCacheFor
	}
	// Keyed by the workspace, so a resolver that serves several never hands
	// one's bucket listing to another (the box serves one).
	if s.cached != nil && s.cachedSlug == ws.Slug && s.now().Sub(s.cachedAt) < cacheFor {
		return s.cached.clone(), nil
	}
	st := s.read(ctx, ws)
	s.cached, s.cachedAt, s.cachedSlug = st, s.now(), ws.Slug
	return st.clone(), nil
}

// clone copies the slices a caller might change.
func (st *MachineStatus) clone() *MachineStatus {
	c := *st
	c.Attention = append([]string{}, st.Attention...)
	c.Jobs = append([]JobStatus{}, st.Jobs...)
	c.Applications.Applications = append([]ApplicationStatus{}, st.Applications.Applications...)
	c.Maintenance.Runs = append([]MaintenanceRun{}, st.Maintenance.Runs...)
	return &c
}

// read reads every part now. Parts use a context of their own, detached
// from the caller's cancellation, since the result is shared by whoever
// waits for it; each is bounded by machinePartTimeout.
func (s *MachineStatusService) read(ctx context.Context, ws *Workspace) *MachineStatus {
	ctx = context.WithoutCancel(ctx)
	st := &MachineStatus{Now: s.now().UTC()}
	var wg sync.WaitGroup
	run := func(f func(context.Context)) {
		wg.Go(func() {
			pctx, cancel := context.WithTimeout(ctx, machinePartTimeout)
			defer cancel()
			f(pctx)
		})
	}
	run(func(ctx context.Context) { st.Backups = s.backups(ctx, ws.EffectiveS3) })
	run(func(ctx context.Context) { st.Jobs = s.jobs(ctx) })
	run(func(ctx context.Context) { st.Applications = s.applications(ctx) })
	run(func(ctx context.Context) { st.Maintenance = s.maintenance(ctx, ws.Slug) })
	s.host(st) // local reads, no network
	wg.Wait()
	st.Attention = st.attention()
	return st
}

func (s *MachineStatusService) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// unknownReason turns a port's error into the reason a part is unknown. A
// refusal, a missing object and an unsupported platform say so; anything
// else (a network error, an unexpected answer) is logged and reported as
// "unavailable", since its text may name internal addresses.
func (s *MachineStatusService) unknownReason(ctx context.Context, part string, err error) string {
	for _, known := range []error{ErrMachineNotPermitted, ErrMachineNotFound, ErrMachineUnsupported} {
		if errors.Is(err, known) {
			return known.Error()
		}
	}
	if s.Logger != nil {
		s.Logger.WarnContext(ctx, "machine status: part unavailable", "part", part, "err", err)
	}
	return unknownUnavailable
}

func (s *MachineStatusService) jobs(ctx context.Context) []JobStatus {
	names := []string{BackupJobName, MaintenanceJobName}
	out := make([]JobStatus, len(names))
	for i, name := range names {
		out[i] = JobStatus{Name: name}
		if s.Cluster == nil {
			out[i].UnknownReason = unknownNotKubernetes
			continue
		}
		cj, err := s.Cluster.GetCronJob(ctx, name)
		if err != nil {
			out[i].UnknownReason = s.unknownReason(ctx, "cronjob "+name, err)
			continue
		}
		out[i].CronJobState = cj
		out[i].LastRunFailed = lastRunFailed(cj)
	}
	return out
}

// lastRunFailed: a run was started after the last success (or there never
// was one) and none is running now. A run that is still going, or retrying,
// is not a failure yet.
func lastRunFailed(cj CronJobState) bool {
	if cj.LastScheduleTime.IsZero() || cj.ActiveRuns > 0 {
		return false
	}
	return cj.LastSuccessfulTime.Before(cj.LastScheduleTime)
}

func (s *MachineStatusService) maintenance(ctx context.Context, slug string) MaintenanceStatus {
	if s.MaintenanceRuns == nil {
		return MaintenanceStatus{UnknownReason: unknownNotConfigured}
	}
	runs, err := s.MaintenanceRuns.ListMaintenanceRuns(ctx, slug, machineMaintenanceRuns)
	if err != nil {
		return MaintenanceStatus{UnknownReason: s.unknownReason(ctx, "maintenance runs", err)}
	}
	return MaintenanceStatus{Runs: runs}
}

func (s *MachineStatusService) applications(ctx context.Context) ApplicationsStatus {
	if s.Cluster == nil {
		return ApplicationsStatus{UnknownReason: unknownNotKubernetes}
	}
	apps, err := s.Cluster.ListApplications(ctx)
	if err != nil {
		return ApplicationsStatus{UnknownReason: s.unknownReason(ctx, "applications", err)}
	}
	out := ApplicationsStatus{Applications: make([]ApplicationStatus, 0, len(apps))}
	for _, a := range apps {
		if a.Name == RootApplication {
			out.RootTargetRevision = a.TargetRevision
		}
		out.Applications = append(out.Applications, ApplicationStatus{
			Name:             a.Name,
			SyncStatus:       a.SyncStatus,
			HealthStatus:     a.HealthStatus,
			Revision:         a.Revision,
			ConditionMessage: conditionMessage(a.Conditions),
		})
	}
	return out
}

// urlCredentialsRE matches a URL's userinfo (scheme://user:pass@host). Argo
// CD's condition messages quote repository URLs.
var urlCredentialsRE = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)[^/@\s]+@`)

// conditionMessage joins an application's condition messages on one line,
// with URL credentials removed before it is cut (a cut must not separate a
// credential from the "@" that identifies it).
func conditionMessage(conditions []string) string {
	parts := make([]string, 0, len(conditions))
	for _, c := range conditions {
		if c = strings.Join(strings.Fields(c), " "); c != "" {
			parts = append(parts, c)
		}
	}
	msg := urlCredentialsRE.ReplaceAllString(strings.Join(parts, "; "), "${1}[redacted]@")
	return cutRunes(msg, conditionMessageMaxLen)
}

func (s *MachineStatusService) host(st *MachineStatus) {
	if s.Host == nil {
		st.Memory.UnknownReason = unknownNotConfigured
		st.MemoryStall.UnknownReason = unknownNotConfigured
		st.IOStall.UnknownReason = unknownNotConfigured
		st.Disk.UnknownReason = unknownNotConfigured
		return
	}
	ctx := context.Background()
	if m, err := s.Host.Memory(); err != nil {
		st.Memory.UnknownReason = s.unknownReason(ctx, "memory", err)
	} else {
		st.Memory = MemoryStatus{MemoryInfo: m, AvailablePercent: percent(m.AvailableBytes, m.TotalBytes)}
	}
	st.MemoryStall = s.stall("memory")
	st.IOStall = s.stall("io")
	if d, err := s.Host.Disk(); err != nil {
		st.Disk.UnknownReason = s.unknownReason(ctx, "disk", err)
	} else {
		// As df: used over what an ordinary user could fill (used + available).
		st.Disk = DiskStatus{DiskInfo: d, UsedPercent: percent(d.UsedBytes, d.UsedBytes+d.AvailableBytes)}
	}
}

func (s *MachineStatusService) stall(resource string) StallStatus {
	si, err := s.Host.Stall(resource)
	if err != nil {
		return StallStatus{UnknownReason: s.unknownReason(context.Background(), resource+" stall", err)}
	}
	return StallStatus{StallInfo: si}
}

func percent(part, whole int64) float64 {
	if whole <= 0 {
		return 0
	}
	return float64(part) * 100 / float64(whole)
}

// attention lists what most likely needs a look. An unknown part adds
// nothing: an older chart without the grants is not a problem of the
// machine.
func (st *MachineStatus) attention() []string {
	out := []string{}
	if line := st.backupAttention(); line != "" {
		out = append(out, line)
	}
	for _, j := range st.Jobs {
		if j.UnknownReason == "" && j.LastRunFailed {
			out = append(out, fmt.Sprintf("job %s: the last run (started %s) failed; last success %s",
				j.Name, j.LastScheduleTime.Format(time.RFC3339), timeOrNever(j.LastSuccessfulTime)))
		}
	}
	for _, a := range st.Applications.Applications {
		if a.SyncStatus != "Synced" || a.HealthStatus != "Healthy" {
			out = append(out, fmt.Sprintf("Argo CD application %s: %s, %s", a.Name, orUnknown(a.SyncStatus), orUnknown(a.HealthStatus)))
		}
	}
	out = append(out, st.Maintenance.attention()...)
	return append(out, st.hostAttention()...)
}

func (st *MachineStatus) backupAttention() string {
	b := st.Backups
	switch {
	case b.UnknownReason != "":
		return ""
	case b.Count == 0 && b.Truncated:
		return "backups: the bucket listing stopped at its limit before finding a backup; check backups/ by hand"
	case b.Count == 0:
		return "backups: no backup found in the bucket"
	case st.Now.Sub(b.NewestAt) > backupMaxAge:
		return fmt.Sprintf("backups: the newest backup was taken %s, more than 36h ago", b.NewestAt.Format(time.RFC3339))
	}
	return ""
}

func (st *MachineStatus) hostAttention() []string {
	var out []string
	if m := st.Memory; m.UnknownReason == "" && m.TotalBytes > 0 && m.AvailablePercent < memoryMinAvailablePct {
		out = append(out, fmt.Sprintf("memory: %.1f%% available (%d MiB of %d MiB)", m.AvailablePercent, m.AvailableBytes>>20, m.TotalBytes>>20))
	}
	if d := st.Disk; d.UnknownReason == "" && d.TotalBytes > 0 && d.UsedPercent > diskMaxUsedPct {
		out = append(out, fmt.Sprintf("disk: %.1f%% full (%d MiB available)", d.UsedPercent, d.AvailableBytes>>20))
	}
	return out
}

func timeOrNever(t time.Time) string {
	if t.IsZero() {
		return "never"
	}
	return t.UTC().Format(time.RFC3339)
}

func orUnknown(s string) string {
	if s == "" {
		return "Unknown"
	}
	return s
}
