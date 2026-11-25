package observe

import (
	"context"
	"errors"
	"maps"
	"os"
	"runtime"
	"slices"
	"sync"
	"time"
)

type Sampler struct {
	mu       sync.RWMutex
	sampleMu sync.Mutex
	current  ResourceSample
	history  []ResourceSample
	next     int
	pid      int
	proc     string
	now      func() time.Time
	interval time.Duration
}

func NewSampler(interval time.Duration, size int) (*Sampler, error) {
	if interval < 50*time.Millisecond || interval > time.Minute || size < 1 || size > 1024 {
		return nil, errors.New("invalid resource observation window")
	}
	return &Sampler{
		history:  make([]ResourceSample, size),
		pid:      os.Getpid(),
		proc:     "/proc/self",
		now:      time.Now,
		interval: interval,
	}, nil
}

func (s *Sampler) Run(ctx context.Context) {
	timer := time.NewTicker(s.interval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			s.Sample()
		}
	}
}

func (s *Sampler) Sample() ResourceSample {
	s.sampleMu.Lock()
	defer s.sampleMu.Unlock()
	at := s.now().UTC()
	missing := make(map[string]string)
	process := readProcess(s.proc, s.pid, missing)
	group := readMemory(s.proc, missing)
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	view := ResourceSample{
		At:          at,
		CompletedAt: s.now().UTC(),
		Process:     process,
		Memory:      group,
		Unavailable: missing,
		Runtime: RuntimeStats{
			Goroutines:   runtime.NumGoroutine(),
			HeapAlloc:    mem.HeapAlloc,
			HeapInUse:    mem.HeapInuse,
			HeapIdle:     mem.HeapIdle,
			HeapReleased: mem.HeapReleased,
			StackInUse:   mem.StackInuse,
			GC:           mem.NumGC,
			GCPauseNanos: mem.PauseTotalNs,
		},
	}
	s.mu.Lock()
	view.Generation = s.current.Generation + 1
	s.current = view
	s.history[s.next] = view
	s.next = (s.next + 1) % len(s.history)
	s.mu.Unlock()
	return cloneSample(view)
}

func cloneUint(n *uint64) *uint64 {
	if n == nil {
		return nil
	}
	v := *n
	return &v
}

func cloneSample(v ResourceSample) ResourceSample {
	v.Unavailable = maps.Clone(v.Unavailable)
	if v.Process.CPU != nil {
		cpu := *v.Process.CPU
		v.Process.CPU = &cpu
	}
	if v.Memory != nil {
		g := *v.Memory
		g.Stat = maps.Clone(g.Stat)
		g.Pressure = g.Pressure.clone()
		if g.IO != nil {
			io := *g.IO
			io.Devices = slices.Clone(io.Devices)
			g.IO = &io
		}
		g.Events = maps.Clone(g.Events)
		g.Peak, g.Max, g.High = cloneUint(g.Peak), cloneUint(g.Max), cloneUint(g.High)
		v.Memory = &g
	}
	return v
}

func (s *Sampler) Latest() ResourceSample {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return cloneSample(s.current)
}

func (s *Sampler) History(after uint64, limit int) ([]ResourceSample, error) {
	if limit < 1 || limit > len(s.history) {
		return nil, errors.New("resource history limit out of range")
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]ResourceSample, 0, limit)
	for i := 0; i < len(s.history) && len(out) < limit; i++ {
		v := s.history[(s.next+i)%len(s.history)]
		if v.Generation > after {
			out = append(out, cloneSample(v))
		}
	}
	return out, nil
}

func (s *Sampler) Capacity() int {
	return len(s.history)
}
