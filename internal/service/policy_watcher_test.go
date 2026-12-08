package service

import (
	"sync"
	"testing"
	"time"

	"budgetcable/internal/policy"
)

func TestTransferWatcherDeliversAppliedShapes(t *testing.T) {
	cfg := policy.Default()
	m, err := policy.New(cfg, 8)
	if err != nil {
		t.Fatal(err)
	}
	w := newTransferWatcher(m)

	var mu sync.Mutex
	var got []policy.Transfer
	stop := w.Subscribe(func(tr policy.Transfer) {
		mu.Lock()
		got = append(got, tr)
		mu.Unlock()
	})
	defer stop()

	// Initial delivery.
	deadline := time.Now().Add(time.Second)
	for {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n >= 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no initial delivery")
		}
		time.Sleep(time.Millisecond)
	}

	// Apply a derating and confirm it reaches the subscriber.
	snap := m.Current()
	next := snap.Config
	next.Transfer.WindowChunks = 1
	if _, err := m.Apply(snap.Revision, next); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(time.Second)
	for {
		mu.Lock()
		last := got[len(got)-1].WindowChunks
		mu.Unlock()
		if last == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("derating not delivered, shapes=%d", len(got))
		}
		time.Sleep(time.Millisecond)
	}
}
