//go:build !linux

package hoststat

import (
	"errors"

	"github.com/fairtier/workspace-api/workspace"
)

var errNotSupported = errors.New("not supported")

func statfs(string) (workspace.DiskInfo, error) {
	return workspace.DiskInfo{}, workspace.ErrMachineUnsupported
}
