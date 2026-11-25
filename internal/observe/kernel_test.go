package observe

import (
	"testing"
	"time"
)

func TestCgroupPathsAndCounters(t *testing.T) {
	name, err := cgroupPath("0::/run/apps/bc\n")
	if err != nil {
		t.Fatal(err)
	}
	mounts := cgroupMounts("25 10 0:55 /run/apps /sys/fs/cgroup rw - cgroup2 cgroup rw")
	if len(mounts) != 1 {
		t.Fatal(mounts)
	}
	mapped, ok := mapGroup(name, mounts[0])
	if !ok || mapped != "/sys/fs/cgroup/bc" {
		t.Fatalf("map %s %v", mapped, ok)
	}
	io, err := parseIO("8:0 wbytes=47 rbytes=11 wios=2 rios=3\n8:2 wbytes=10 rbytes=100 wios=8 rios=7")
	if err != nil || io.Totals.ReadBytes != 111 || io.Totals.WriteOps != 10 {
		t.Fatalf("io: %+v %v", io, err)
	}
	pressure, err := parsePressure("some avg10=0.01 avg60=0.10 avg300=0.05 total=37\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=1")
	if err != nil || pressure.Some.TotalMicros != 37 || pressure.Full.TotalMicros != 1 {
		t.Fatalf("pressure: %+v %v", pressure, err)
	}
}

func TestIntervalNeverReportsCounterResetAsWork(t *testing.T) {
	first := ResourceSample{
		Generation: 1, At: time.Unix(100, 0),
		Process: Process{PID: 7, StartTicks: 1, RSSBytes: 150, ReadBytes: 26},
		Memory:  &MemoryGroup{Path: "/", Current: 100, Events: map[string]uint64{"oom": 1}},
	}
	second := ResourceSample{
		Generation: 2, At: time.Unix(101, 0),
		Process: Process{PID: 7, StartTicks: 1, RSSBytes: 130, ReadBytes: 21},
		Memory:  &MemoryGroup{Path: "/", Current: 90, Events: map[string]uint64{"oom": 1}},
	}
	d, err := diffSamples(first, second)
	if err != nil || d.SignedChanges["rss_bytes"] != -20 || d.SignedChanges["group_memory_current"] != -10 ||
		d.Unavailable["process_read_bytes"] == "" {
		t.Fatalf("delta: %+v %v", d, err)
	}
}
