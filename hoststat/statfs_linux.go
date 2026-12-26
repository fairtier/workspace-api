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
	if st.Bsize <= 0 {
		return workspace.DiskInfo{}, errors.New("statfs: no block size")
	}
	bs := int64(st.Bsize) // int32 on 32-bit platforms
	return workspace.DiskInfo{
		TotalBytes:     int64(st.Blocks) * bs,
		AvailableBytes: int64(st.Bavail) * bs,
		UsedBytes:      int64(st.Blocks-st.Bfree) * bs,
	}, nil
}
