package policy

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestStateRoundTripAcrossRestart(t *testing.T) {
	s, err := OpenState(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	m, err := New(Default(), 4)
	if err != nil {
		t.Fatal(err)
	}
	m.SetPersist(s.Save)
	if err := s.Save(m.Snapshots()); err != nil {
		t.Fatal(err)
	}
	changed := m.Current().Config
	changed.Transfer.WindowChunks = 2
	if _, err := m.Apply(1, changed); err != nil {
		t.Fatal(err)
	}
	history, found, err := s.Load()
	if err != nil || !found {
		t.Fatalf("load: %v found=%v", err, found)
	}
	restarted, err := NewFromHistory(history, 4)
	if err != nil {
		t.Fatal(err)
	}
	current := restarted.Current()
	if current.Revision != 2 || current.Config.Transfer.WindowChunks != 2 {
		t.Fatalf("restart lost the acknowledged policy: %+v", current)
	}
	// An If-Match quoting the pre-restart revision must still be accepted.
	if _, err := restarted.Apply(1, changed); !errors.Is(err, ErrStale) {
		t.Fatalf("stale credential became valid again: %v", err)
	}
	// History explains the restored judgment.
	if len(restarted.History()) != 2 {
		t.Fatalf("history: %+v", restarted.History())
	}
}

func TestPersistFailureRejectsChange(t *testing.T) {
	m, err := New(Default(), 2)
	if err != nil {
		t.Fatal(err)
	}
	m.SetPersist(func([]Snapshot) error { return ErrPersist })
	changed := m.Current().Config
	changed.Transfer.WindowChunks = 2
	if _, err := m.Apply(1, changed); !errors.Is(err, ErrPersist) {
		t.Fatalf("apply: %v", err)
	}
	if got := m.Current(); got.Revision != 1 || got.Config.Transfer.WindowChunks == 2 {
		t.Fatalf("failed persist mutated memory: %+v", got)
	}
	select {
	case <-m.changed:
		t.Fatal("persist failure notified watchers")
	default:
	}
}

func TestStateRejectsCorruption(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenState(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := s.Load(); err != nil || found {
		t.Fatalf("missing state: found=%v err=%v", found, err)
	}
	if err := os.MkdirAll(filepath.Join(dir, stateDirectory), 0700); err != nil {
		t.Fatal(err)
	}
	bad := []byte(`{"version":1,"current":{},"history":[]}`)
	if err := os.WriteFile(filepath.Join(dir, stateDirectory, stateFileName), bad, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Load(); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("corruption accepted: %v", err)
	}
}

func TestStateCapTrimsHistory(t *testing.T) {
	m, err := New(Default(), 2)
	if err != nil {
		t.Fatal(err)
	}
	cfg := m.Current().Config
	for i := 0; i < 4; i++ {
		cfg.Transfer.WindowChunks = 2 + i
		if _, err := m.Apply(m.Current().Revision, cfg); err != nil {
			t.Fatal(err)
		}
	}
	history := m.Snapshots()
	if len(history) != 2 || history[len(history)-1].Revision != m.Current().Revision {
		t.Fatalf("history cap: %+v", history)
	}
}
