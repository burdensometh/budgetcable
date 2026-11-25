package observe

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type Process struct {
	CPU               *ProcessCPU `json:"cpu,omitempty"`
	PID               int         `json:"pid"`
	StartTicks        uint64      `json:"start_ticks,omitempty"`
	RSSBytes          uint64      `json:"rss_bytes,omitempty"`
	AnonymousRSSBytes uint64      `json:"anonymous_rss_bytes,omitempty"`
	FileRSSBytes      uint64      `json:"file_rss_bytes,omitempty"`
	VirtualBytes      uint64      `json:"virtual_bytes,omitempty"`
	PeakRSSBytes      uint64      `json:"peak_rss_bytes,omitempty"`
	Threads           uint64      `json:"threads,omitempty"`
	FDCount           int         `json:"fd_count,omitempty"`
	ReadBytes         uint64      `json:"read_bytes,omitempty"`
	WriteBytes        uint64      `json:"write_bytes,omitempty"`
	ReadCalls         uint64      `json:"read_calls,omitempty"`
	WriteCalls        uint64      `json:"write_calls,omitempty"`
}

type MemoryGroup struct {
	IO       *GroupIO          `json:"io,omitempty"`
	Pressure GroupPressure     `json:"pressure"`
	Path     string            `json:"path"`
	Mount    string            `json:"mount"`
	Current  uint64            `json:"current_bytes"`
	Peak     *uint64           `json:"peak_bytes,omitempty"`
	Max      *uint64           `json:"max_bytes,omitempty"`
	High     *uint64           `json:"high_bytes,omitempty"`
	Stat     map[string]uint64 `json:"stat,omitempty"`
	Events   map[string]uint64 `json:"events,omitempty"`
}

type RuntimeStats struct {
	Goroutines   int    `json:"goroutines"`
	HeapAlloc    uint64 `json:"heap_alloc_bytes"`
	HeapInUse    uint64 `json:"heap_inuse_bytes"`
	HeapIdle     uint64 `json:"heap_idle_bytes"`
	HeapReleased uint64 `json:"heap_released_bytes"`
	StackInUse   uint64 `json:"stack_inuse_bytes"`
	GC           uint32 `json:"gc_cycles"`
	GCPauseNanos uint64 `json:"gc_pause_ns"`
}

type ResourceSample struct {
	At          time.Time         `json:"at"`
	CompletedAt time.Time         `json:"completed_at"`
	Generation  uint64            `json:"generation"`
	Process     Process           `json:"process"`
	Runtime     RuntimeStats      `json:"runtime"`
	Memory      *MemoryGroup      `json:"memory_cgroup,omitempty"`
	Unavailable map[string]string `json:"unavailable,omitempty"`
}

const maxProcFile = 1 << 20

func fieldsMap(src io.Reader, convert func([]string) (string, uint64, bool)) (map[string]uint64, error) {
	out := make(map[string]uint64)
	sc := bufio.NewScanner(io.LimitReader(src, maxProcFile))
	sc.Buffer(make([]byte, 4096), maxProcFile)
	for sc.Scan() {
		if k, v, ok := convert(strings.Fields(sc.Text())); ok {
			out[k] = v
		}
	}
	return out, sc.Err()
}

func metricsFile(p string, convert func([]string) (string, uint64, bool)) (map[string]uint64, error) {
	file, err := os.Open(p)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return fieldsMap(file, convert)
}

func numeric(cols []string) (string, uint64, bool) {
	if len(cols) < 2 {
		return "", 0, false
	}
	v, err := strconv.ParseUint(cols[1], 10, 64)
	return strings.TrimSuffix(cols[0], ":"), v, err == nil
}

func statusField(cols []string) (string, uint64, bool) {
	key, value, ok := numeric(cols)
	if !ok {
		return "", 0, false
	}
	switch key {
	case "VmRSS", "RssAnon", "RssFile", "VmSize", "VmHWM":
		return key, value * 1024, len(cols) == 3 && cols[2] == "kB" && value <= ^uint64(0)/1024
	case "Threads":
		return key, value, true
	}
	return "", 0, false
}

func smallFile(p string) (string, error) {
	file, err := os.Open(p)
	if err != nil {
		return "", err
	}
	defer file.Close()
	b, err := io.ReadAll(io.LimitReader(file, maxProcFile+1))
	if err != nil {
		return "", err
	}
	if len(b) > maxProcFile {
		return "", errors.New("kernel record too large")
	}
	return string(b), nil
}

func startTicks(stat string) (uint64, error) {
	fields := procStatFields(stat)
	const index = 19
	if len(fields) <= index {
		return 0, errors.New("process stat has no starttime")
	}
	return strconv.ParseUint(fields[index], 10, 64)
}

func readProcess(src string, pid int, unavailable map[string]string) Process {
	p := Process{PID: pid}
	stat, err := smallFile(filepath.Join(src, "stat"))
	if err == nil {
		p.StartTicks, err = startTicks(stat)
		if cpu, cpuErr := procCPUFields(stat); cpuErr == nil {
			p.CPU = cpu
		} else {
			unavailable["process_cpu"] = cpuErr.Error()
		}
	}
	if err != nil {
		unavailable["process_stat"] = err.Error()
	}
	status, err := metricsFile(filepath.Join(src, "status"), statusField)
	if err != nil {
		unavailable["process_status"] = err.Error()
	} else {
		p.RSSBytes = status["VmRSS"]
		p.AnonymousRSSBytes = status["RssAnon"]
		p.FileRSSBytes = status["RssFile"]
		p.VirtualBytes = status["VmSize"]
		p.PeakRSSBytes = status["VmHWM"]
		p.Threads = status["Threads"]
	}
	files, err := os.ReadDir(filepath.Join(src, "fd"))
	if err != nil {
		unavailable["process_fds"] = err.Error()
	} else {
		// For /proc/self/fd, ReadDir sees its own directory descriptor.
		p.FDCount = len(files)
		if filepath.Base(src) == "self" && p.FDCount > 0 {
			p.FDCount--
		}
	}
	ioStats, err := metricsFile(filepath.Join(src, "io"), numeric)
	if err != nil {
		unavailable["process_io"] = err.Error()
	} else {
		p.ReadBytes, p.WriteBytes = ioStats["read_bytes"], ioStats["write_bytes"]
		p.ReadCalls, p.WriteCalls = ioStats["syscr"], ioStats["syscw"]
	}
	return p
}

func cgroupPath(raw string) (string, error) {
	for _, line := range strings.Split(raw, "\n") {
		fields := strings.SplitN(line, ":", 3)
		if len(fields) == 3 && fields[0] == "0" && fields[1] == "" && strings.HasPrefix(fields[2], "/") {
			return path.Clean(fields[2]), nil
		}
	}
	return "", errors.New("unified cgroup v2 membership unavailable")
}

var mountEscapes = strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)

type mount struct {
	root  string
	place string
}

func cgroupMounts(raw string) []mount {
	var found []mount
	for _, line := range strings.Split(raw, "\n") {
		left, right, ok := strings.Cut(line, " - ")
		if !ok {
			continue
		}
		before, after := strings.Fields(left), strings.Fields(right)
		if len(before) < 6 || len(after) < 1 || after[0] != "cgroup2" {
			continue
		}
		found = append(found, mount{
			root:  path.Clean(mountEscapes.Replace(before[3])),
			place: mountEscapes.Replace(before[4]),
		})
	}
	return found
}

func mapGroup(name string, m mount) (string, bool) {
	if m.root == "/" {
		return filepath.Join(m.place, strings.TrimPrefix(name, "/")), true
	}
	if name == m.root {
		return m.place, true
	}
	if name == "/" {
		// A private cgroup namespace may expose its host subtree mounted at its root.
		return m.place, true
	}
	if last, ok := strings.CutPrefix(name, m.root+"/"); ok {
		return filepath.Join(m.place, last), true
	}
	return "", false
}

func memoryNumber(root, name string) (*uint64, error) {
	raw, err := smallFile(filepath.Join(root, name))
	if err != nil {
		return nil, err
	}
	val := strings.TrimSpace(raw)
	if val == "max" {
		return nil, nil
	}
	n, err := strconv.ParseUint(val, 10, 64)
	if err != nil {
		return nil, err
	}
	return &n, nil
}

func readMemory(src string, unavailable map[string]string) *MemoryGroup {
	membership, err := smallFile(filepath.Join(src, "cgroup"))
	if err != nil {
		unavailable["memory_cgroup"] = err.Error()
		return nil
	}
	name, err := cgroupPath(membership)
	if err != nil {
		unavailable["memory_cgroup"] = err.Error()
		return nil
	}
	details, err := smallFile(filepath.Join(src, "mountinfo"))
	if err != nil {
		unavailable["memory_cgroup"] = err.Error()
		return nil
	}
	for _, m := range cgroupMounts(details) {
		dir, ok := mapGroup(name, m)
		if !ok {
			continue
		}
		now, err := memoryNumber(dir, "memory.current")
		if err != nil || now == nil {
			continue
		}
		group := &MemoryGroup{Path: name, Mount: dir, Current: *now, Pressure: readGroupPressure(dir, unavailable)}
		group.IO = collectGroupIO(dir, unavailable)
		group.Peak = optionalMemory(dir, "memory.peak", unavailable)
		group.Max = optionalMemory(dir, "memory.max", unavailable)
		group.High = optionalMemory(dir, "memory.high", unavailable)
		if stat, err := metricsFile(filepath.Join(dir, "memory.stat"), numeric); err == nil {
			group.Stat = stat
		} else {
			unavailable["memory.stat"] = err.Error()
		}
		if events, err := metricsFile(filepath.Join(dir, "memory.events"), numeric); err == nil {
			group.Events = events
		} else {
			unavailable["memory.events"] = err.Error()
		}
		return group
	}
	unavailable["memory_cgroup"] = fmt.Sprintf("no readable memory controller for %s", name)
	return nil
}

func optionalMemory(dir, name string, unavailable map[string]string) *uint64 {
	n, err := memoryNumber(dir, name)
	if err != nil {
		unavailable[name] = err.Error()
	}
	return n
}
