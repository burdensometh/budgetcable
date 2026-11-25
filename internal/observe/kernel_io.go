package observe

import (
	"errors"
	"io/fs"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

type DeviceIO struct {
	Major        uint64 `json:"major"`
	Minor        uint64 `json:"minor"`
	ReadBytes    uint64 `json:"read_bytes"`
	WriteBytes   uint64 `json:"write_bytes"`
	ReadOps      uint64 `json:"read_ops"`
	WriteOps     uint64 `json:"write_ops"`
	DiscardBytes uint64 `json:"discard_bytes"`
	DiscardOps   uint64 `json:"discard_ops"`
}

type GroupIO struct {
	Devices []DeviceIO `json:"devices"`
	Totals  DeviceIO   `json:"totals"`
}

func parseDevice(key string) (DeviceIO, error) {
	major, minor, ok := strings.Cut(key, ":")
	if !ok {
		return DeviceIO{}, errors.New("invalid io.stat device")
	}
	a, err := strconv.ParseUint(major, 10, 32)
	if err != nil {
		return DeviceIO{}, err
	}
	b, err := strconv.ParseUint(minor, 10, 32)
	if err != nil {
		return DeviceIO{}, err
	}
	return DeviceIO{Major: a, Minor: b}, nil
}

func parseDeviceIO(tokens []string) (DeviceIO, error) {
	item, err := parseDevice(tokens[0])
	if err != nil {
		return DeviceIO{}, err
	}
	seen := make(map[string]bool, 6)
	for _, token := range tokens[1:] {
		k, v, ok := strings.Cut(token, "=")
		if !ok || seen[k] {
			return DeviceIO{}, errors.New("invalid io.stat field")
		}
		seen[k] = true
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return DeviceIO{}, err
		}
		switch k {
		case "rbytes":
			item.ReadBytes = n
		case "wbytes":
			item.WriteBytes = n
		case "rios":
			item.ReadOps = n
		case "wios":
			item.WriteOps = n
		case "dbytes":
			item.DiscardBytes = n
		case "dios":
			item.DiscardOps = n
		}
	}
	return item, nil
}

func (sum *DeviceIO) add(item DeviceIO) {
	sum.ReadBytes += item.ReadBytes
	sum.WriteBytes += item.WriteBytes
	sum.ReadOps += item.ReadOps
	sum.WriteOps += item.WriteOps
	sum.DiscardBytes += item.DiscardBytes
	sum.DiscardOps += item.DiscardOps
}

func parseIO(raw string) (*GroupIO, error) {
	io := &GroupIO{Devices: make([]DeviceIO, 0)}
	seen := make(map[[2]uint64]bool)
	for _, line := range strings.Split(raw, "\n") {
		cols := strings.Fields(line)
		if len(cols) == 0 {
			continue
		}
		item, err := parseDeviceIO(cols)
		if err != nil {
			return nil, err
		}
		key := [2]uint64{item.Major, item.Minor}
		if seen[key] {
			return nil, errors.New("repeated io.stat device")
		}
		seen[key] = true
		io.Totals.add(item)
		io.Devices = append(io.Devices, item)
	}
	sort.Slice(io.Devices, func(i, j int) bool {
		a, b := io.Devices[i], io.Devices[j]
		if a.Major == b.Major {
			return a.Minor < b.Minor
		}
		return a.Major < b.Major
	})
	return io, nil
}

func collectGroupIO(dir string, unavailable map[string]string) *GroupIO {
	path := filepath.Join(dir, "io.stat")
	b, err := smallFile(path)
	if err == nil {
		v, parseErr := parseIO(b)
		if parseErr == nil {
			return v
		}
		err = parseErr
	}
	if errors.Is(err, fs.ErrNotExist) {
		unavailable["io.stat"] = "controller file absent"
	} else {
		unavailable["io.stat"] = err.Error()
	}
	return nil
}

type ProcessCPU struct {
	UserTicks   uint64 `json:"user_ticks"`
	SystemTicks uint64 `json:"system_ticks"`
	MinorFaults uint64 `json:"minor_faults"`
	MajorFaults uint64 `json:"major_faults"`
}

func procStatFields(raw string) []string {
	end := strings.LastIndexByte(raw, ')')
	if end < 0 {
		return nil
	}
	return strings.Fields(raw[end+1:])
}

func procCPUFields(raw string) (*ProcessCPU, error) {
	entries := procStatFields(raw)
	// The slice begins at the state field, field number 3.
	if len(entries) < 13 {
		return nil, errors.New("process stat CPU fields unavailable")
	}
	const minorFault = 7
	const majorFault = 9
	const userTime = 11
	const systemTime = 12
	c := &ProcessCPU{}
	fields := []struct {
		index int
		out   *uint64
	}{
		{minorFault, &c.MinorFaults}, {majorFault, &c.MajorFaults},
		{userTime, &c.UserTicks}, {systemTime, &c.SystemTicks},
	}
	for _, f := range fields {
		n, err := strconv.ParseUint(entries[f.index], 10, 64)
		if err != nil {
			return nil, err
		}
		*f.out = n
	}
	return c, nil
}
