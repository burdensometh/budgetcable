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
