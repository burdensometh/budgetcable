package admission

import (
	"context"
	"errors"
	"testing"
	"time"

	"budgetcable/internal/policy"
)

func TestQueueIsolationAndRelease(t *testing.T) {
	cfg := policy.Default()
	cfg.DefaultTenant.Sessions = 1
	m, err := policy.New(cfg, 4)
	if err != nil {
		t.Fatal(err)
	}
	g := New(m)
	first, err := g.Acquire(context.Background(), Request{Tenant: "a", Size: 120})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	outcome := make(chan error, 1)
	go func() {
		l, err := g.Acquire(ctx, Request{Tenant: "a", Size: 500})
		if l != nil {
			l.Release()
		}
		outcome <- err
	}()
	limit := time.Now().Add(500 * time.Millisecond)
	for g.Status().Total.Queued == 0 && time.Now().Before(limit) {
		time.Sleep(time.Millisecond)
	}
	if g.Status().Total.Queued != 1 {
		t.Fatal("request never entered queue")
	}
	other, err := g.Acquire(context.Background(), Request{Tenant: "b", Size: 20})
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-outcome; !errors.Is(err, context.Canceled) {
		t.Fatalf("queued cancellation: %v", err)
	}
	first.Release()
	first.Release()
	other.Release()
	if total := g.Status().Total; total != (Usage{}) {
		t.Fatalf("leaked lease: %+v", total)
	}
}

func TestPauseRejectsAndRestoreReopens(t *testing.T) {
	cfg := policy.Default()
	m, err := policy.New(cfg, 4)
	if err != nil {
		t.Fatal(err)
	}
	g := New(m)
	cfg.Tenants = map[string]policy.Tenant{"a": {Limits: cfg.DefaultTenant.Limits, Paused: true}}
	snapshot, err := m.Apply(1, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.Acquire(context.Background(), Request{Tenant: "a", Size: 1}); !errors.Is(err, ErrPaused) {
		t.Fatalf("pause: %v", err)
	}
	next, err := m.Restore(snapshot.Revision, 1)
	if err != nil {
		t.Fatal(err)
	}
	admitted, err := g.Acquire(context.Background(), Request{Tenant: "a", Size: 1})
	if err != nil || admitted.Grant().Revision != next.Revision {
		t.Fatalf("restore: %v", err)
	}
	admitted.Release()
}

func TestRereserveShrinksActiveLeases(t *testing.T) {
	cfg := policy.Default()
	cfg.Transfer.ChunkBytes = 4 * policy.KiB
	cfg.Transfer.WindowChunks = 4 // 16 KiB window
	m, err := policy.New(cfg, 4)
	if err != nil {
		t.Fatal(err)
	}
	g := New(m)

	// Six large transfers reserve the full window each: 6 * 16 KiB.
	const window = 16 * policy.KiB
	leases := make([]*Lease, 0, 6)
	for i := 0; i < 6; i++ {
		lease, err := g.Acquire(context.Background(), Request{Tenant: "slow", Size: 1 << 20})
		if err != nil {
			t.Fatalf("admit %d: %v", i, err)
		}
		leases = append(leases, lease)
	}
	if got := g.Status().Total.ReservedBytes; got != 6*window {
		t.Fatalf("reserved before derating = %d, want %d", got, 6*window)
	}

	// Lower the budgets and the transfer window while the six transfers run.
	cfg.Global.Bytes = 32 * policy.KiB
	cfg.DefaultTenant.Bytes = 32 * policy.KiB
	cfg.Transfer.WindowChunks = 1 // 4 KiB window
	if _, err := m.Apply(1, cfg); err != nil {
		t.Fatalf("apply derating: %v", err)
	}
	g.Reevaluate()

	if got := g.Status().Total.ReservedBytes; got != 6*4*policy.KiB {
		t.Fatalf("reserved after derating = %d, want %d", got, 6*4*policy.KiB)
	}
	if g.Status().OverLimit {
		t.Fatal("gate should not report over-limit after rereservation")
	}

	// The third tenant now gets admitted immediately within the new budget.
	third, err := g.Acquire(context.Background(), Request{Tenant: "fast", Size: 8})
	if err != nil {
		t.Fatalf("third tenant admission: %v", err)
	}
	if third.Grant().Reservation != 8 {
		t.Fatalf("third reservation = %d, want 8", third.Grant().Reservation)
	}
	third.Release()

	for _, lease := range leases {
		lease.Release()
	}
	if total := g.Status().Total; total != (Usage{}) {
		t.Fatalf("leaked leases after release: %+v", total)
	}
}

func TestRereserveGrowsWithOriginalSize(t *testing.T) {
	cfg := policy.Default()
	cfg.Transfer.ChunkBytes = 4 * policy.KiB
	cfg.Transfer.WindowChunks = 1 // 4 KiB window
	m, err := policy.New(cfg, 4)
	if err != nil {
		t.Fatal(err)
	}
	g := New(m)

	// An 8 KiB request is capped at the 4 KiB window initially.
	lease, err := g.Acquire(context.Background(), Request{Tenant: "a", Size: 8 * policy.KiB})
	if err != nil {
		t.Fatal(err)
	}
	if got := lease.Grant().Reservation; got != 4*policy.KiB {
		t.Fatalf("initial reservation = %d, want 4 KiB", got)
	}

	cfg.Transfer.WindowChunks = 4 // 16 KiB window
	if _, err := m.Apply(1, cfg); err != nil {
		t.Fatal(err)
	}
	g.Reevaluate()
	// The lease remembers its 8 KiB request and grows only up to that.
	if got := lease.Grant().Reservation; got != 8*policy.KiB {
		t.Fatalf("grown reservation = %d, want 8 KiB (capped by request size)", got)
	}
	lease.Release()
}
