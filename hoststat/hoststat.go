// Package hoststat reads the host's memory, pressure stall information and
// root filesystem size for the machine status, from /proc and statfs.
//
// Inside a container these are the host's: /proc/meminfo and
// /proc/pressure/* are not namespaced (no lxcfs on a machine), and statfs of
// the container's root reports the filesystem its overlay lives on, the
// machine's disk.
package hoststat

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/fairtier/workspace-api/workspace"
)

// Reader reads the host. The zero value reads /proc and "/".
type Reader struct {
	// Proc is the proc filesystem's root; empty is /proc.
	Proc string
	// Root is the path whose filesystem Disk reports; empty is "/".
	Root string
}

func (r Reader) proc(name string) string {
	root := r.Proc
	if root == "" {
		root = "/proc"
	}
	return filepath.Join(root, name)
}

func (r Reader) root() string {
	if r.Root == "" {
		return "/"
	}
	return r.Root
}

// maxProcFile bounds a /proc read; meminfo is a few KiB.
const maxProcFile = 64 << 10

func readSmall(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	buf := make([]byte, maxProcFile)
	n, err := f.Read(buf)
	if err != nil && n == 0 {
		return nil, err
	}
	return buf[:n], nil
}

// Memory reads MemTotal and MemAvailable from /proc/meminfo.
func (r Reader) Memory() (workspace.MemoryInfo, error) {
	b, err := readSmall(r.proc("meminfo"))
	if errors.Is(err, fs.ErrNotExist) {
		return workspace.MemoryInfo{}, workspace.ErrMachineUnsupported
	}
	if err != nil {
		return workspace.MemoryInfo{}, fmt.Errorf("read meminfo: %w", err)
	}
	var m workspace.MemoryInfo
	var haveTotal, haveAvail bool
	sc := bufio.NewScanner(bytes.NewReader(b))
	for sc.Scan() {
		key, val, ok := strings.Cut(sc.Text(), ":")
		if !ok {
			continue
		}
		switch key {
		case "MemTotal":
			m.TotalBytes, haveTotal = kib(val)
		case "MemAvailable":
			m.AvailableBytes, haveAvail = kib(val)
		}
	}
	if !haveTotal || !haveAvail {
		return workspace.MemoryInfo{}, errors.New("meminfo: no MemTotal or MemAvailable")
	}
	return m, nil
}

// kib parses a meminfo value ("  16303404 kB") into bytes.
func kib(val string) (int64, bool) {
	f := strings.Fields(val)
	if len(f) == 0 {
		return 0, false
	}
	n, err := strconv.ParseInt(f[0], 10, 64)
	if err != nil || n < 0 {
		return 0, false
	}
	if len(f) > 1 && f[1] == "kB" {
		n *= 1024
	}
	return n, true
}

// Stall reads /proc/pressure/<resource>:
//
//	some avg10=0.00 avg60=0.00 avg300=0.00 total=0
//	full avg10=0.00 avg60=0.00 avg300=0.00 total=0
//
// A kernel without PSI (no /proc/pressure) is ErrMachineUnsupported.
func (r Reader) Stall(resource string) (workspace.StallInfo, error) {
	if resource != "memory" && resource != "io" && resource != "cpu" {
		return workspace.StallInfo{}, fmt.Errorf("unknown pressure resource %q", resource)
	}
	b, err := readSmall(r.proc(filepath.Join("pressure", resource)))
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, errNotSupported) {
		return workspace.StallInfo{}, workspace.ErrMachineUnsupported
	}
	if err != nil {
		return workspace.StallInfo{}, fmt.Errorf("read pressure %s: %w", resource, err)
	}
	return parseStall(b, resource)
}

func parseStall(b []byte, resource string) (workspace.StallInfo, error) {
	var si workspace.StallInfo
	var some bool
	sc := bufio.NewScanner(bytes.NewReader(b))
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		if len(f) == 0 {
			continue
		}
		switch f[0] {
		case "some":
			si.SomeAvg10, si.SomeAvg60, si.SomeAvg300 = averages(f[1:])
			some = true
		case "full":
			si.FullAvg10, si.FullAvg60, si.FullAvg300 = averages(f[1:])
		}
	}
	if !some {
		return workspace.StallInfo{}, fmt.Errorf("pressure %s: no \"some\" line", resource)
	}
	return si, nil
}

func averages(fields []string) (a10, a60, a300 float64) {
	for _, kv := range fields {
		k, v, _ := strings.Cut(kv, "=")
		x, err := strconv.ParseFloat(v, 64)
		if err != nil {
			continue
		}
		switch k {
		case "avg10":
			a10 = x
		case "avg60":
			a60 = x
		case "avg300":
			a300 = x
		}
	}
	return a10, a60, a300
}

// Disk reports the root filesystem's size (statfs).
func (r Reader) Disk() (workspace.DiskInfo, error) {
	return statfs(r.root())
}
