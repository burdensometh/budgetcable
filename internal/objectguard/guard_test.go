package objectguard

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestLeaseFencesOnReplace(t *testing.T) {
	g := New()
	key := KeyName("alpha", "digest-1")
	lease := g.Watch(context.Background(), []string{key})
	defer lease.Release()

	if err := lease.Check(); err != nil {
		t.Fatalf("fresh lease should be valid: %v", err)
	}
	select {
	case <-lease.Context().Done():
		t.Fatal("lease context must not be canceled before replace")
	default:
	}

	g.Replace(key)

	if err := lease.Check(); !errors.Is(err, ErrReplaced) {
		t.Fatalf("Check after replace = %v, want ErrReplaced", err)
	}
	select {
	case <-lease.Context().Done():
	case <-time.After(time.Second):
		t.Fatal("lease context should be canceled by Replace")
	}

	lease.Release()
	lease.Release() // idempotent
	g.mu.Lock()
	if len(g.keys[key].watches) != 0 {
		g.mu.Unlock()
		t.Fatalf("watch registration leaked: %d", len(g.keys[key].watches))
	}
	g.mu.Unlock()
}

func TestWatchDeduplicatesKeysAndIsolatesIdentities(t *testing.T) {
	g := New()
	k1 := KeyName("alpha", "d1")
	k2 := KeyName("bravo", "d1")
	lease := g.Watch(context.Background(), []string{k1, k1, k2})
	defer lease.Release()

	if len(lease.entries) != 2 {
		t.Fatalf("entries = %d, want 2 distinct keys", len(lease.entries))
	}
	if len(g.keys[k1].watches) != 1 || len(g.keys[k2].watches) != 1 {
		t.Fatal("one watch per distinct key expected")
	}

	// Replacing an unrelated identity must not fence this lease.
	other := KeyName("alpha", "d-other")
	g.Replace(other)
	if err := lease.Check(); err != nil {
		t.Fatalf("unrelated replace must not fence lease: %v", err)
	}
	if err := lease.Context().Err(); err != nil {
		t.Fatalf("lease context canceled by unrelated replace: %v", err)
	}

	// Replacing one watched key cancels the whole transfer lease.
	g.Replace(k1)
	if err := lease.Check(); !errors.Is(err, ErrReplaced) {
		t.Fatalf("Check = %v, want ErrReplaced", err)
	}
	select {
	case <-lease.Context().Done():
	case <-time.After(time.Second):
		t.Fatal("lease context should cancel when any watched key switches")
	}
}

func TestWatchWithoutKeysIsInert(t *testing.T) {
	g := New()
	lease := g.Watch(context.Background(), nil)
	if len(lease.entries) != 0 || lease.Check() != nil {
		t.Fatal("empty watch should be a valid no-op lease")
	}
	lease.Release()
}

func TestDeliveryBarrierSerializesReplace(t *testing.T) {
	g := New()
	key := KeyName("alpha", "barrier")
	lease := g.Watch(context.Background(), []string{key})
	defer lease.Release()
	k := g.Key(key)

	inside := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- lease.WithDelivery(func() error {
			close(inside)
			<-release
			return nil
		})
	}()
	<-inside

	replaceDone := make(chan struct{})
	go func() {
		g.Replace(key)
		close(replaceDone)
	}()

	// The switch must wait for the guarded flush critical section.
	select {
	case <-replaceDone:
		t.Fatal("Replace completed while a delivery barrier was held")
	case <-time.After(50 * time.Millisecond):
	}
	if k.generation.Load() != 0 {
		t.Fatal("generation must not flip before the barrier drains")
	}
	close(release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("guarded delivery: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("WithDelivery did not return")
	}
	select {
	case <-replaceDone:
	case <-time.After(time.Second):
		t.Fatal("Replace did not complete after barrier release")
	}
	if err := lease.Check(); !errors.Is(err, ErrReplaced) {
		t.Fatalf("Check after switch = %v, want ErrReplaced", err)
	}
}
