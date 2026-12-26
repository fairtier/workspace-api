package workspace

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fairtier/workspace-api/core"
)

// fakeBucket answers ListObjectsV2 like S3 over a fixed set of keys: sorted,
// grouped at the delimiter, pageSize keys (and prefixes) a page.
type fakeBucket struct {
	keys     map[string]int64
	pageSize int
	err      error

	mu    sync.Mutex
	calls []string
}

func (b *fakeBucket) ListObjects(_ context.Context, _ core.S3Config, prefix, delimiter, token string) (ObjectListing, error) {
	b.mu.Lock()
	b.calls = append(b.calls, prefix)
	b.mu.Unlock()
	if b.err != nil {
		return ObjectListing{}, b.err
	}
	var entries []string // keys and "prefix/" entries, sorted
	seen := map[string]bool{}
	for k := range b.keys {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		rest := k[len(prefix):]
		if i := strings.Index(rest, delimiter); delimiter != "" && i >= 0 {
			cp := prefix + rest[:i+len(delimiter)]
			if !seen[cp] {
				seen[cp] = true
				entries = append(entries, cp)
			}
			continue
		}
		entries = append(entries, k)
	}
	slices.Sort(entries)
	start := 0
	if token != "" {
		_, _ = fmt.Sscan(token, &start)
	}
	size := b.pageSize
	if size == 0 {
		size = 1000
	}
	end := min(start+size, len(entries))
	var out ObjectListing
	for _, e := range entries[start:end] {
		if seen[e] {
			out.CommonPrefixes = append(out.CommonPrefixes, e)
		} else {
			out.Objects = append(out.Objects, ObjectInfo{Key: e, Size: b.keys[e]})
		}
	}
	if end < len(entries) {
		out.NextToken = fmt.Sprint(end)
	}
	return out, nil
}

type fakeCluster struct {
	cronJobs map[string]CronJobState
	cronErr  error
	apps     []ArgoApplication
	appsErr  error
}

func (c *fakeCluster) GetCronJob(_ context.Context, name string) (CronJobState, error) {
	if c.cronErr != nil {
		return CronJobState{}, c.cronErr
	}
	cj, ok := c.cronJobs[name]
	if !ok {
		return CronJobState{}, ErrMachineNotFound
	}
	return cj, nil
}

func (c *fakeCluster) ListApplications(context.Context) ([]ArgoApplication, error) {
	return c.apps, c.appsErr
}

type fakeHost struct {
	mem      MemoryInfo
	memErr   error
	stall    map[string]StallInfo
	stallErr error
	disk     DiskInfo
	diskErr  error
}

func (h *fakeHost) Memory() (MemoryInfo, error) { return h.mem, h.memErr }
func (h *fakeHost) Stall(r string) (StallInfo, error) {
	if h.stallErr != nil {
		return StallInfo{}, h.stallErr
	}
	return h.stall[r], nil
}
func (h *fakeHost) Disk() (DiskInfo, error) { return h.disk, h.diskErr }

var machineNow = time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

func testS3() core.S3Config {
	return core.S3Config{Bucket: "b", Endpoint: "https://s3.example.test", AccessKeyID: "k", SecretAccessKey: "s"}
}

func machineService(objects ObjectLister, cluster ClusterReader, host HostReader) *MachineStatusService {
	s := &MachineStatusService{
		Workspaces: &StaticResolver{Workspace: Workspace{Slug: "acme", CasdoorOrg: "customer-acme", EffectiveS3: testS3()}},
		Host:       host,
		Now:        func() time.Time { return machineNow },
	}
	// Typed nils must stay nil interfaces.
	if objects != nil {
		s.Objects = objects
	}
	if cluster != nil {
		s.Cluster = cluster
	}
	return s
}

func healthyHost() *fakeHost {
	return &fakeHost{
		mem:   MemoryInfo{TotalBytes: 4 << 30, AvailableBytes: 2 << 30},
		stall: map[string]StallInfo{"memory": {SomeAvg10: 1.5, FullAvg300: 0.25}, "io": {SomeAvg60: 3}},
		disk:  DiskInfo{TotalBytes: 100 << 30, AvailableBytes: 60 << 30, UsedBytes: 35 << 30},
	}
}

func healthyCluster() *fakeCluster {
	return &fakeCluster{
		cronJobs: map[string]CronJobState{
			BackupJobName: {Schedule: "41 2 * * *", LastScheduleTime: machineNow.Add(-9 * time.Hour), LastSuccessfulTime: machineNow.Add(-8 * time.Hour)},
			MaintenanceJobName: {
				Schedule: "17 1 * * *", LastScheduleTime: machineNow.Add(-11 * time.Hour), LastSuccessfulTime: machineNow.Add(-10 * time.Hour),
			},
		},
		apps: []ArgoApplication{
			{Name: RootApplication, TargetRevision: "abc123", SyncStatus: "Synced", HealthStatus: "Healthy", Revision: "abc123"},
			{Name: "duckflight", SyncStatus: "Synced", HealthStatus: "Healthy", Revision: "abc123"},
		},
	}
}

// The backup's own files are counted; a dataset called `backups` with
// tables called `postgres` and `gitea` (and others) is not, nor is a file
// whose name only resembles a backup.
func TestMachineStatus_BackupsCountOnlyTheBackupsOwnFiles(t *testing.T) {
	bucket := &fakeBucket{pageSize: 2, keys: map[string]int64{
		// Two nightly backups.
		"backups/postgres/gitea/postgres_gitea_20261225_024100.sql.gz":                 100,
		"backups/postgres/workspace_api/postgres_workspace_api_20261225_024100.sql.gz": 200,
		"backups/gitea/gitea_data_20261225_024100.tar.gz":                              300,
		"backups/gitea/gitea_config_20261225_024100.tar.gz":                            10,
		"backups/postgres/gitea/postgres_gitea_20261226_024100.sql.gz":                 110,
		"backups/postgres/workspace_api/postgres_workspace_api_20261226_024100.sql.gz": 220,
		"backups/gitea/gitea_data_20261226_024100.tar.gz":                              330,
		"backups/gitea/gitea_config_20261226_024100.tar.gz":                            11,
		// A dlt dataset `backups`: tables `postgres`, `gitea` and `orders`.
		"backups/postgres/data/postgres_x_20271231_235959.sql.gz.parquet": 1,
		"backups/postgres/metadata/00001-abc.metadata.json":               1,
		"backups/gitea/data/gitea_data_20271231_235959.tar.gz":            1,
		"backups/gitea/metadata/v1.metadata.json":                         1,
		"backups/orders/data/part-0.parquet":                              1,
		"backups/postgres/postgres_x_20271231_235959.sql.gz":              1,
		// Look-alikes: wrong shape, impossible date, different directory.
		"backups/gitea/gitea_data_2027123_235959.tar.gz":   1,
		"backups/gitea/gitea_data_20271399_235959.tar.gz":  1,
		"backups/gitea/gitea_logs_20271231_235959.tar.gz":  1,
		"backups/gitea/gitea_data_20271231_235959.tar.gz~": 1,
		"other/gitea/gitea_data_20271231_235959.tar.gz":    1,
	}}
	st, err := machineService(bucket, healthyCluster(), healthyHost()).GetMachineStatus(context.Background(), "alice")
	if err != nil {
		t.Fatal(err)
	}
	b := st.Backups
	want := BackupStatus{Count: 2, NewestAt: time.Date(2026, 12, 26, 2, 41, 0, 0, time.UTC), NewestSizeBytes: 671, NewestFiles: 4}
	if b != want {
		t.Errorf("backups = %+v, want %+v", b, want)
	}
	// Never a listing of backups/ as a whole, or of a dataset table's
	// directory below the first level.
	for _, p := range bucket.calls {
		if p == "backups/" || strings.Count(p, "/") > 3 {
			t.Errorf("listed %q", p)
		}
	}
	if len(st.Attention) != 0 {
		t.Errorf("attention = %q", st.Attention)
	}
}

func TestMachineStatus_BackupAttention(t *testing.T) {
	old := &fakeBucket{keys: map[string]int64{"backups/gitea/gitea_data_20261224_235900.tar.gz": 1}}
	st, err := machineService(old, healthyCluster(), healthyHost()).GetMachineStatus(context.Background(), "alice")
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Attention) != 1 || !strings.Contains(st.Attention[0], "2026-12-24T23:59:00Z, more than 36h ago") {
		t.Errorf("attention = %q", st.Attention)
	}

	empty := &fakeBucket{keys: map[string]int64{"backups/orders/data/x.parquet": 1}}
	st, _ = machineService(empty, healthyCluster(), healthyHost()).GetMachineStatus(context.Background(), "alice")
	if st.Backups.Count != 0 || len(st.Attention) != 1 || !strings.Contains(st.Attention[0], "no backup") {
		t.Errorf("backups = %+v, attention = %q", st.Backups, st.Attention)
	}
}

// A refused or failed read is a reason, never an error of the call, and
// adds no attention line.
func TestMachineStatus_UnknownPartsAreReasonsNotErrors(t *testing.T) {
	refused := fmt.Errorf("s3 list: HTTP 403: %w", ErrMachineNotPermitted)
	cluster := &fakeCluster{cronErr: ErrMachineNotPermitted, appsErr: ErrMachineNotPermitted}
	host := &fakeHost{
		memErr: errors.New("read meminfo: io error at 10.0.0.1"), stallErr: ErrMachineUnsupported,
		diskErr: errors.New("statfs: boom"),
	}
	st, err := machineService(&fakeBucket{err: refused}, cluster, host).GetMachineStatus(context.Background(), "alice")
	if err != nil {
		t.Fatal(err)
	}
	if st.Backups.UnknownReason != "not permitted" || st.Applications.UnknownReason != "not permitted" {
		t.Errorf("backups %+v, applications %+v", st.Backups, st.Applications)
	}
	for _, j := range st.Jobs {
		if j.UnknownReason != "not permitted" || j.LastRunFailed {
			t.Errorf("job = %+v", j)
		}
	}
	// An unexpected error's text (it may name internal addresses) is not
	// passed on.
	if st.Memory.UnknownReason != "unavailable" || st.Disk.UnknownReason != "unavailable" ||
		st.MemoryStall.UnknownReason != "not supported here" || st.IOStall.UnknownReason != "not supported here" {
		t.Errorf("host parts = %+v %+v %+v %+v", st.Memory, st.Disk, st.MemoryStall, st.IOStall)
	}
	if len(st.Attention) != 0 {
		t.Errorf("attention = %q", st.Attention)
	}

	// No ports at all: outside Kubernetes, nothing configured.
	none := &MachineStatusService{Workspaces: &StaticResolver{Workspace: Workspace{Slug: "acme"}}}
	st, err = none.GetMachineStatus(context.Background(), "alice")
	if err != nil {
		t.Fatal(err)
	}
	if st.Backups.UnknownReason != "not configured" || st.Applications.UnknownReason != "not on Kubernetes" ||
		st.Jobs[0].UnknownReason != "not on Kubernetes" || st.Disk.UnknownReason != "not configured" {
		t.Errorf("status = %+v", st)
	}
	// A CronJob that is not there (backups turned off) says so.
	cl := healthyCluster()
	delete(cl.cronJobs, MaintenanceJobName)
	st, _ = machineService(&fakeBucket{}, cl, healthyHost()).GetMachineStatus(context.Background(), "alice")
	if st.Jobs[1].Name != MaintenanceJobName || st.Jobs[1].UnknownReason != "not found" {
		t.Errorf("jobs = %+v", st.Jobs)
	}
}

func TestLastRunFailed(t *testing.T) {
	t0 := machineNow
	for _, tc := range []struct {
		name string
		cj   CronJobState
		want bool
	}{
		{"never ran", CronJobState{}, false},
		{"succeeded after its start", CronJobState{LastScheduleTime: t0, LastSuccessfulTime: t0.Add(time.Hour)}, false},
		{"started after the last success", CronJobState{LastScheduleTime: t0, LastSuccessfulTime: t0.Add(-23 * time.Hour)}, true},
		{"still running", CronJobState{LastScheduleTime: t0, LastSuccessfulTime: t0.Add(-23 * time.Hour), ActiveRuns: 1}, false},
		{"never succeeded", CronJobState{LastScheduleTime: t0}, true},
		{"never succeeded, running", CronJobState{LastScheduleTime: t0, ActiveRuns: 1}, false},
	} {
		if got := lastRunFailed(tc.cj); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestMachineStatus_AttentionLines(t *testing.T) {
	bucket := &fakeBucket{keys: map[string]int64{"backups/gitea/gitea_data_20261226_024100.tar.gz": 1}}
	cl := healthyCluster()
	cj := cl.cronJobs[BackupJobName]
	cj.LastSuccessfulTime = machineNow.Add(-33 * time.Hour)
	cl.cronJobs[BackupJobName] = cj
	cl.apps = append(cl.apps,
		ArgoApplication{Name: "rill", SyncStatus: "OutOfSync", HealthStatus: "Healthy"},
		ArgoApplication{
			Name: "dlt", SyncStatus: "Synced", HealthStatus: "Degraded",
			Conditions: []string{"ComparisonError: rpc error: failed to fetch https://deploy:ghp_s3cret@git.example.test/repo.git\n  while comparing"},
		},
		ArgoApplication{Name: "lakekeeper"},
	)
	host := healthyHost()
	host.mem = MemoryInfo{TotalBytes: 4 << 30, AvailableBytes: 300 << 20}
	host.disk = DiskInfo{TotalBytes: 100 << 30, AvailableBytes: 5 << 30, UsedBytes: 90 << 30}
	st, err := machineService(bucket, cl, host).GetMachineStatus(context.Background(), "alice")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		"job box-backup: the last run (started 2026-12-26T03:00:00Z) failed; last success 2026-12-25T03:00:00Z",
		"Argo CD application rill: OutOfSync, Healthy",
		"Argo CD application dlt: Synced, Degraded",
		"Argo CD application lakekeeper: Unknown, Unknown",
		"memory: 7.3% available (300 MiB of 4096 MiB)",
		"disk: 94.7% full (5120 MiB available)",
	}
	if !slices.Equal(st.Attention, want) {
		t.Errorf("attention =\n%s\nwant\n%s", strings.Join(st.Attention, "\n"), strings.Join(want, "\n"))
	}
	if st.Applications.RootTargetRevision != "abc123" {
		t.Errorf("root target revision = %q", st.Applications.RootTargetRevision)
	}
	msg := st.Applications.Applications[3].ConditionMessage
	if strings.Contains(msg, "s3cret") || !strings.Contains(msg, "https://[redacted]@git.example.test") || strings.Contains(msg, "\n") {
		t.Errorf("condition message = %q", msg)
	}
	if st.MemoryStall.SomeAvg10 != 1.5 || st.IOStall.SomeAvg60 != 3 {
		t.Errorf("stalls = %+v %+v", st.MemoryStall, st.IOStall)
	}
}

func TestConditionMessage_RedactsBeforeCutting(t *testing.T) {
	long := strings.Repeat("x", conditionMessageMaxLen-20) + " https://user:tok3n_that_is_long@host/x"
	got := conditionMessage([]string{long})
	if strings.Contains(got, "tok3n") || len([]rune(got)) > conditionMessageMaxLen {
		t.Errorf("message = %q", got)
	}
	if got := conditionMessage([]string{"a: one", "", "b:   two\nlines"}); got != "a: one; b: two lines" {
		t.Errorf("joined = %q", got)
	}
}

// The listing stops at its limits and says so.
func TestMachineStatus_BackupListingIsBounded(t *testing.T) {
	keys := map[string]int64{"backups/gitea/gitea_data_20261226_024100.tar.gz": 1}
	for i := range maxBackupDatabases + 5 {
		keys[fmt.Sprintf("backups/postgres/db%03d/postgres_db%03d_20261226_024100.sql.gz", i, i)] = 1
	}
	bucket := &fakeBucket{keys: keys}
	st, _ := machineService(bucket, healthyCluster(), healthyHost()).GetMachineStatus(context.Background(), "alice")
	if !st.Backups.Truncated || st.Backups.Count != 1 || st.Backups.NewestFiles != maxBackupDatabases+1 {
		t.Errorf("backups = %+v", st.Backups)
	}
	if len(bucket.calls) != maxBackupDatabases+2 {
		t.Errorf("%d listings", len(bucket.calls))
	}
}

func TestMachineStatus_UnknownCallerIsAnError(t *testing.T) {
	s := machineService(&fakeBucket{}, nil, nil)
	if _, err := s.GetMachineStatus(context.Background(), "other-org/mallory"); !errors.Is(err, ErrWorkspaceNotFound) {
		t.Errorf("err = %v for a caller of another organization", err)
	}
}

// One read serves every caller for CacheFor; concurrent callers wait for it
// rather than starting their own.
func TestMachineStatus_ReadOnceThenCached(t *testing.T) {
	bucket := &fakeBucket{keys: map[string]int64{"backups/gitea/gitea_data_20261226_024100.tar.gz": 1}}
	now := machineNow
	s := machineService(bucket, healthyCluster(), healthyHost())
	s.Now = func() time.Time { return now }
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if _, err := s.GetMachineStatus(context.Background(), "alice"); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	reads := len(bucket.calls)
	if reads != 2 { // postgres/, then gitea_ (no databases)
		t.Fatalf("%d listings for 8 concurrent callers", reads)
	}
	st, _ := s.GetMachineStatus(context.Background(), "alice")
	st.Attention = append(st.Attention, "changed by a caller")
	now = now.Add(machineStatusCacheFor + time.Second)
	again, _ := s.GetMachineStatus(context.Background(), "alice")
	if len(bucket.calls) != reads*2 || len(again.Attention) != 0 {
		t.Errorf("after the cache: %d listings, attention %q", len(bucket.calls), again.Attention)
	}
}

// A listing that stopped at its limit before any backup is not "no backup".
func TestMachineStatus_TruncatedWithoutBackupSaysSo(t *testing.T) {
	st := &MachineStatus{Now: machineNow, Backups: BackupStatus{Truncated: true}}
	if got := st.backupAttention(); !strings.Contains(got, "stopped at its limit") {
		t.Errorf("attention = %q", got)
	}
}
