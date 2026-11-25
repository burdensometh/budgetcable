package observe

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strconv"
	"strings"
)

type PressureSeries struct {
	Avg10       float64 `json:"avg10"`
	Avg60       float64 `json:"avg60"`
	Avg300      float64 `json:"avg300"`
	TotalMicros uint64  `json:"total_micros"`
}

type Pressure struct {
	Some *PressureSeries `json:"some,omitempty"`
	Full *PressureSeries `json:"full,omitempty"`
}

type GroupPressure struct {
	Memory *Pressure `json:"memory,omitempty"`
	IO     *Pressure `json:"io,omitempty"`
	CPU    *Pressure `json:"cpu,omitempty"`
}

func validAverage(s string) (float64, error) {
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 || v > 100 {
		return 0, errors.New("unexpected pressure average")
	}
	return v, nil
}

func parseSeries(fields []string) (*PressureSeries, error) {
	p := &PressureSeries{}
	seen := make(map[string]bool, 4)
	for _, field := range fields {
		k, v, ok := strings.Cut(field, "=")
		if !ok || seen[k] {
			return nil, errors.New("malformed pressure field")
		}
		seen[k] = true
		var err error
		switch k {
		case "avg10":
			p.Avg10, err = validAverage(v)
		case "avg60":
			p.Avg60, err = validAverage(v)
		case "avg300":
			p.Avg300, err = validAverage(v)
		case "total":
			p.TotalMicros, err = strconv.ParseUint(v, 10, 64)
		}
		if err != nil {
			return nil, err
		}
	}
	if !(seen["avg10"] && seen["avg60"] && seen["avg300"] && seen["total"]) {
		return nil, errors.New("incomplete pressure series")
	}
	return p, nil
}

func parsePressure(raw string) (*Pressure, error) {
	pressure := &Pressure{}
	for _, line := range strings.Split(raw, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		slot := &pressure.Some
		switch fields[0] {
		case "some":
		case "full":
			slot = &pressure.Full
		default:
			continue
		}
		if *slot != nil {
			return nil, errors.New("duplicate pressure series")
		}
		parsed, err := parseSeries(fields[1:])
		if err != nil {
			return nil, fmt.Errorf("pressure %s: %w", fields[0], err)
		}
		*slot = parsed
	}
	if pressure.Some == nil && pressure.Full == nil {
		return nil, errors.New("pressure file empty")
	}
	return pressure, nil
}

func pressureFile(dir, name string, missing map[string]string) *Pressure {
	raw, err := smallFile(filepath.Join(dir, name))
	if err == nil {
		result, parseErr := parsePressure(raw)
		if parseErr == nil {
			return result
		}
		err = parseErr
	}
	missing[name] = err.Error()
	return nil
}

func readGroupPressure(dir string, missing map[string]string) GroupPressure {
	return GroupPressure{
		Memory: pressureFile(dir, "memory.pressure", missing),
		IO:     pressureFile(dir, "io.pressure", missing),
		CPU:    pressureFile(dir, "cpu.pressure", missing),
	}
}

func clonePressure(v *Pressure) *Pressure {
	if v == nil {
		return nil
	}
	out := Pressure{}
	if v.Some != nil {
		some := *v.Some
		out.Some = &some
	}
	if v.Full != nil {
		full := *v.Full
		out.Full = &full
	}
	return &out
}

func (g GroupPressure) clone() GroupPressure {
	return GroupPressure{
		Memory: clonePressure(g.Memory), IO: clonePressure(g.IO), CPU: clonePressure(g.CPU),
	}
}
