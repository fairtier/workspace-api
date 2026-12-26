//go:build linux

package hoststat

import (
	"errors"
	"fmt"
	"syscall"

	"github.com/fairtier/workspace-api/workspace"
)

// errNotSupported: reading a /proc/pressure file of a kernel built with PSI
// but booted with psi=0 fails with EOPNOTSUPP.
var errNotSupported = syscall.EOPNOTSUPP

func statfs(path string) (workspace.DiskInfo, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return workspace.DiskInfo{}, fmt.Errorf("statfs %s: %w", path, err)
	}
	// Linux counts blocks in f_frsize units, as df does; f_bsize is the
	// preferred I/O size. Both are int32 on 32-bit platforms.
	bs := int64(st.Frsize)
	if bs <= 0 {
		bs = int64(st.Bsize)
	}
	if bs <= 0 {
		return workspace.DiskInfo{}, errors.New("statfs: no block size")
	}
	return workspace.DiskInfo{
		TotalBytes:     int64(st.Blocks) * bs,
		AvailableBytes: int64(st.Bavail) * bs,
		UsedBytes:      int64(st.Blocks-st.Bfree) * bs,
	}, nil
}
