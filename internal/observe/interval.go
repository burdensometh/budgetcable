package observe

import (
	"errors"
	"maps"
	"time"
)

var ErrSampleGone = errors.New("resource sample is outside the observation window")
var ErrSampleOrder = errors.New("resource sample interval is invalid")
var ErrSampleBoundary = errors.New("process or cgroup changed across samples")

type Delta struct {
	First         uint64            `json:"first"`
	Last          uint64            `json:"last"`
	Start         time.Time         `json:"start"`
	End           time.Time         `json:"end"`
	ElapsedNanos  int64             `json:"elapsed_ns"`
	PID           int               `json:"pid"`
	Group         string            `json:"memory_cgroup,omitempty"`
	Counters      map[string]uint64 `json:"counters"`
	SignedChanges map[string]int64  `json:"gauge_changes"`
	Unavailable   map[string]string `json:"unavailable,omitempty"`
}

func (s *Sampler) Interval(first, last uint64) (Delta, error) {
	if first == 0 || last != 0 && last <= first {
		return Delta{}, ErrSampleOrder
	}
	s.mu.RLock()
	from, foundFrom := s.findSample(first)
	to, foundTo := s.findSample(last)
	s.mu.RUnlock()
	if !foundFrom || !foundTo {
		return Delta{}, ErrSampleGone
	}
	return diffSamples(from, to)
}

func (s *Sampler) findSample(generation uint64) (ResourceSample, bool) {
	if generation == 0 {
		return s.current, s.current.Generation != 0
	}
	for _, sample := range s.history {
		if sample.Generation == generation {
			return sample, true
		}
	}
	return ResourceSample{}, false
}

func diffSamples(a, b ResourceSample) (Delta, error) {
	if b.Generation <= a.Generation || !b.At.After(a.At) {
		return Delta{}, ErrSampleOrder
	}
	if a.Process.PID != b.Process.PID || a.Process.StartTicks != b.Process.StartTicks {
		return Delta{}, ErrSampleBoundary
	}
	if a.Memory != nil && b.Memory != nil &&
		(a.Memory.Path != b.Memory.Path || a.Memory.Mount != b.Memory.Mount) {
		return Delta{}, ErrSampleBoundary
	}
	d := Delta{
		First: a.Generation, Last: b.Generation, Start: a.At, End: b.At,
		ElapsedNanos: int64(b.At.Sub(a.At)), PID: a.Process.PID,
		Counters: make(map[string]uint64), SignedChanges: make(map[string]int64),
		Unavailable: make(map[string]string),
	}
	if a.Process.StartTicks == 0 {
		d.Unavailable["start_ticks"] = "process identity is incomplete"
	}
	d.gauge("go_heap_inuse_bytes", a.Runtime.HeapInUse, b.Runtime.HeapInUse)
	d.counter("go_gc_pause_ns", a.Runtime.GCPauseNanos, b.Runtime.GCPauseNanos)
	d.counter("go_gc_cycles", uint64(a.Runtime.GC), uint64(b.Runtime.GC))
	procDeltas(&d, a, b)
	groupDeltas(&d, a.Memory, b.Memory)
	return d, nil
}

func (d Delta) gauge(key string, from, to uint64) {
	const maxDelta = uint64(1<<63 - 1)
	if to >= from && to-from <= maxDelta {
		d.SignedChanges[key] = int64(to - from)
	} else if from > to && from-to <= maxDelta {
		d.SignedChanges[key] = -int64(from - to)
	} else {
		d.Unavailable[key] = "difference overflows signed 64-bit value"
	}
}

func (d Delta) counter(key string, from, to uint64) {
	if to < from {
		d.Unavailable[key] = "counter reset or source changed"
		return
	}
	d.Counters[key] = to - from
}

func bothObservations(a, b ResourceSample, key string) bool {
	return a.Unavailable[key] == "" && b.Unavailable[key] == ""
}

func procDeltas(d *Delta, a, b ResourceSample) {
	left, right := a.Process, b.Process
	if bothObservations(a, b, "process_status") {
		d.gauge("rss_bytes", left.RSSBytes, right.RSSBytes)
		d.gauge("rss_anon_bytes", left.AnonymousRSSBytes, right.AnonymousRSSBytes)
	}
	if bothObservations(a, b, "process_fds") {
		d.gauge("file_descriptors", uint64(left.FDCount), uint64(right.FDCount))
	}
	if bothObservations(a, b, "process_io") {
		d.counter("process_read_bytes", left.ReadBytes, right.ReadBytes)
		d.counter("process_write_bytes", left.WriteBytes, right.WriteBytes)
		d.counter("process_read_calls", left.ReadCalls, right.ReadCalls)
		d.counter("process_write_calls", left.WriteCalls, right.WriteCalls)
	}
	if left.CPU != nil && right.CPU != nil {
		d.counter("cpu_user_ticks", left.CPU.UserTicks, right.CPU.UserTicks)
		d.counter("cpu_system_ticks", left.CPU.SystemTicks, right.CPU.SystemTicks)
		d.counter("major_faults", left.CPU.MajorFaults, right.CPU.MajorFaults)
		d.counter("minor_faults", left.CPU.MinorFaults, right.CPU.MinorFaults)
	}
}

func groupDeltas(d *Delta, a, b *MemoryGroup) {
	if a == nil || b == nil {
		d.Unavailable["memory_cgroup"] = "cgroup absent in one or both samples"
		return
	}
	d.Group = b.Path
	d.gauge("group_memory_current", a.Current, b.Current)
	tracked := []string{"anon", "file", "sock", "kernel_stack", "pagetables"}
	for _, k := range tracked {
		from, ok := a.Stat[k]
		to, also := b.Stat[k]
		if ok && also {
			d.gauge("group_memory_"+k, from, to)
		}
	}
	for k, v := range maps.All(a.Events) {
		if to, ok := b.Events[k]; ok {
			d.counter("group_memory_event_"+k, v, to)
		}
	}
	if a.IO != nil && b.IO != nil {
		left, right := a.IO.Totals, b.IO.Totals
		d.counter("group_io_read_bytes", left.ReadBytes, right.ReadBytes)
		d.counter("group_io_write_bytes", left.WriteBytes, right.WriteBytes)
		d.counter("group_io_read_ops", left.ReadOps, right.ReadOps)
		d.counter("group_io_write_ops", left.WriteOps, right.WriteOps)
	}
}
