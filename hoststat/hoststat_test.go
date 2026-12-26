package hoststat

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/fairtier/workspace-api/workspace"
)

func fakeProc(t *testing.T, files map[string]string) Reader {
	t.Helper()
	dir := t.TempDir()
	for name, content := range files {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return Reader{Proc: dir}
}

const meminfo = `MemTotal:        3911336 kB
MemFree:          201876 kB
MemAvailable:    1530220 kB
Buffers:           61012 kB
HugePages_Total:       0
`

func TestMemory(t *testing.T) {
	m, err := fakeProc(t, map[string]string{"meminfo": meminfo}).Memory()
	if err != nil {
		t.Fatal(err)
	}
	if m.TotalBytes != 3911336*1024 || m.AvailableBytes != 1530220*1024 {
		t.Errorf("memory = %+v", m)
	}
	// A kernel too old for MemAvailable says nothing rather than a guess.
	if _, err := fakeProc(t, map[string]string{"meminfo": "MemTotal: 1 kB\n"}).Memory(); err == nil {
		t.Error("no error without MemAvailable")
	}
	if _, err := fakeProc(t, nil).Memory(); !errors.Is(err, workspace.ErrMachineUnsupported) {
		t.Errorf("no meminfo: %v", err)
	}
}

func TestStall(t *testing.T) {
	r := fakeProc(t, map[string]string{
		"pressure/memory": "some avg10=1.25 avg60=0.50 avg300=0.10 total=12345\nfull avg10=0.75 avg60=0.25 avg300=0.05 total=678\n",
		"pressure/io":     "some avg10=12.00 avg60=8.50 avg300=3.33 total=1\nfull avg10=10.00 avg60=7.00 avg300=2.00 total=1\n",
		"pressure/cpu":    "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
	})
	m, err := r.Stall("memory")
	if err != nil {
		t.Fatal(err)
	}
	if (m != workspace.StallInfo{SomeAvg10: 1.25, SomeAvg60: 0.5, SomeAvg300: 0.1, FullAvg10: 0.75, FullAvg60: 0.25, FullAvg300: 0.05}) {
		t.Errorf("memory = %+v", m)
	}
	io, err := r.Stall("io")
	if err != nil || io.SomeAvg300 != 3.33 || io.FullAvg10 != 10 {
		t.Errorf("io = %+v, %v", io, err)
	}
	if _, err := r.Stall("cpu"); err != nil {
		t.Errorf("cpu (no full line): %v", err)
	}
	if _, err := r.Stall("../meminfo"); err == nil {
		t.Error("a path outside /proc/pressure was read")
	}
	if _, err := fakeProc(t, nil).Stall("memory"); !errors.Is(err, workspace.ErrMachineUnsupported) {
		t.Errorf("no PSI: %v", err)
	}
	if _, err := fakeProc(t, map[string]string{"pressure/memory": "garbage\n"}).Stall("memory"); err == nil {
		t.Error("no error for a file without a some line")
	}
}

func TestDisk(t *testing.T) {
	d, err := Reader{Root: t.TempDir()}.Disk()
	if runtime.GOOS != "linux" {
		if !errors.Is(err, workspace.ErrMachineUnsupported) {
			t.Errorf("non-Linux: %v", err)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if d.TotalBytes <= 0 || d.AvailableBytes < 0 || d.UsedBytes < 0 || d.AvailableBytes+d.UsedBytes > d.TotalBytes {
		t.Errorf("disk = %+v", d)
	}
}

// On a Linux host the real files parse (what the machine status reads in
// production).
func TestRealHost(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux only")
	}
	if m, err := (Reader{}).Memory(); err != nil || m.TotalBytes <= 0 || m.AvailableBytes <= 0 {
		t.Errorf("memory = %+v, %v", m, err)
	}
	if _, err := os.Stat("/proc/pressure/memory"); err == nil {
		if _, err := (Reader{}).Stall("memory"); err != nil {
			t.Errorf("stall: %v", err)
		}
	}
}
