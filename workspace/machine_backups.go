package workspace

import (
	"context"
	"regexp"
	"strings"
	"time"

	"github.com/fairtier/workspace-api/core"
)

// The machine's backup files, as workspace-gitops charts/backup writes them
// to the workspace's bucket, at its root (no key prefix):
//
//	backups/postgres/<db>/postgres_<db>_<YYYYMMDD_HHMMSS>.sql.gz
//	backups/gitea/gitea_data_<YYYYMMDD_HHMMSS>.tar.gz
//	backups/gitea/gitea_config_<YYYYMMDD_HHMMSS>.tar.gz
//
// backups/ is not the backup's alone: a dlt dataset called `backups` keeps
// its tables in backups/<table>/, a table may be called `postgres` or
// `gitea`, and its files must not count as backups. So the listing asks the
// bucket only for these shapes — a delimiter keeps every listing to one
// directory level, and a prefix to the file name's start — and each key is
// matched whole, as the backup's own clean-up matches it (its rclone
// --include patterns).
const (
	backupsPrefix      = "backups/"
	postgresBackupsDir = backupsPrefix + "postgres/"
	giteaBackupsDir    = backupsPrefix + "gitea/"
)

var (
	postgresBackupRE = regexp.MustCompile(`^backups/postgres/[^/]+/postgres_[^/]*_([0-9]{8}_[0-9]{6})\.sql\.gz$`)
	giteaBackupRE    = regexp.MustCompile(`^backups/gitea/gitea_(?:data|config)_([0-9]{8}_[0-9]{6})\.tar\.gz$`)
)

// Listing limits: a machine has a handful of databases and a few weeks of
// nightly files, so these are far above a real listing and only bound one
// that is not (a dataset table called `postgres` with many partitions).
const (
	maxBackupDatabases = 64
	maxBackupKeys      = 20000
	maxListPages       = 50
)

// backupLayout is the timestamp layout in the file names (UTC).
const backupLayout = "20060102_150405"

func (s *MachineStatusService) backups(ctx context.Context, cfg core.S3Config) BackupStatus {
	if s.Objects == nil || cfg.Bucket == "" || cfg.Endpoint == "" || cfg.AccessKeyID == "" || cfg.SecretAccessKey == "" {
		return BackupStatus{UnknownReason: unknownNotConfigured}
	}
	w := &backupWalk{list: s.Objects, cfg: cfg, sets: map[string]*backupSet{}}
	if err := w.walk(ctx); err != nil {
		return BackupStatus{UnknownReason: s.unknownReason(ctx, "backups", err)}
	}
	return w.status()
}

// backupSet is one backup: the files sharing one timestamp.
type backupSet struct {
	size  int64
	files int
}

type backupWalk struct {
	list      ObjectLister
	cfg       core.S3Config
	sets      map[string]*backupSet
	keys      int
	truncated bool
}

func (w *backupWalk) walk(ctx context.Context) error {
	var databases []string
	err := w.pages(ctx, postgresBackupsDir, func(p ObjectListing) {
		databases = append(databases, p.CommonPrefixes...)
	})
	if err != nil {
		return err
	}
	if len(databases) > maxBackupDatabases {
		databases, w.truncated = databases[:maxBackupDatabases], true
	}
	for _, dir := range databases {
		if !strings.HasPrefix(dir, postgresBackupsDir) || strings.Count(dir, "/") != 3 {
			continue
		}
		if err := w.files(ctx, dir+"postgres_", postgresBackupRE); err != nil {
			return err
		}
	}
	return w.files(ctx, giteaBackupsDir+"gitea_", giteaBackupRE)
}

// files counts the objects under prefix whose whole key matches re.
func (w *backupWalk) files(ctx context.Context, prefix string, re *regexp.Regexp) error {
	return w.pages(ctx, prefix, func(p ObjectListing) {
		for _, o := range p.Objects {
			m := re.FindStringSubmatch(o.Key)
			if m == nil {
				continue
			}
			set := w.sets[m[1]]
			if set == nil {
				set = &backupSet{}
				w.sets[m[1]] = set
			}
			set.size += o.Size
			set.files++
		}
	})
}

// pages lists one directory level under prefix, page by page, within the
// limits; past them it stops and marks the result truncated.
func (w *backupWalk) pages(ctx context.Context, prefix string, page func(ObjectListing)) error {
	token := ""
	for range maxListPages {
		if w.keys >= maxBackupKeys {
			w.truncated = true
			return nil
		}
		p, err := w.list.ListObjects(ctx, w.cfg, prefix, "/", token)
		if err != nil {
			return err
		}
		w.keys += len(p.Objects) + len(p.CommonPrefixes)
		page(p)
		if p.NextToken == "" {
			return nil
		}
		token = p.NextToken
	}
	w.truncated = true
	return nil
}

func (w *backupWalk) status() BackupStatus {
	out := BackupStatus{Truncated: w.truncated}
	newest := ""
	for ts := range w.sets {
		if _, err := time.Parse(backupLayout, ts); err != nil {
			continue // a name with an impossible date (month 13) is not ours
		}
		out.Count++
		if ts > newest {
			newest = ts
		}
	}
	if newest == "" {
		return out
	}
	out.NewestAt, _ = time.Parse(backupLayout, newest)
	out.NewestSizeBytes = w.sets[newest].size
	out.NewestFiles = w.sets[newest].files
	return out
}
