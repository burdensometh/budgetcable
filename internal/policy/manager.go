package policy

import (
	"encoding/json"
	"fmt"
	"math"
	"sync"
	"time"
)

type Snapshot struct {
	Revision     uint64    `json:"revision"`
	Fingerprint  string    `json:"fingerprint"`
	AppliedAt    time.Time `json:"applied_at"`
	RestoredFrom uint64    `json:"restored_from,omitempty"`
	Config       Config    `json:"config"`
}

type Entry struct {
	Revision     uint64    `json:"revision"`
	Fingerprint  string    `json:"fingerprint"`
	AppliedAt    time.Time `json:"applied_at"`
	RestoredFrom uint64    `json:"restored_from,omitempty"`
}

func (s Snapshot) Entry() Entry {
	return Entry{s.Revision, s.Fingerprint, s.AppliedAt, s.RestoredFrom}
}

func (s Snapshot) clone() Snapshot {
	s.Config = s.Config.Clone()
	return s
}

type Preview struct {
	Expected          uint64   `json:"expected_revision"`
	Candidate         string   `json:"candidate_fingerprint"`
	Changed           []string `json:"changed"`
	WindowBytesBefore int64    `json:"window_bytes_before"`
	WindowBytesAfter  int64    `json:"window_bytes_after"`
}

type Manager struct {
	mu       sync.RWMutex
	capacity int
	current  Snapshot
	history  []Snapshot
	now      func() time.Time
	changed  chan struct{}
}

func New(config Config, history int) (*Manager, error) {
	if history < 1 || history > 256 {
		return nil, fmt.Errorf("%w: policy history out of range", ErrInvalid)
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	config = config.Clone()
	key, err := fingerprint(config)
	if err != nil {
		return nil, err
	}
	initial := Snapshot{Revision: 1, Fingerprint: key, AppliedAt: time.Now().UTC(), Config: config}
	return &Manager{
		capacity: history,
		current:  initial,
		history:  []Snapshot{initial},
		now:      time.Now,
		changed:  make(chan struct{}),
	}, nil
}

func (m *Manager) Current() Snapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.current.clone()
}

func (m *Manager) Watch() (Snapshot, <-chan struct{}) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.current.clone(), m.changed
}

func (m *Manager) History() []Entry {
	m.mu.RLock()
	defer m.mu.RUnlock()
	history := make([]Entry, 0, len(m.history))
	for i := len(m.history) - 1; i >= 0; i-- {
		history = append(history, m.history[i].Entry())
	}
	return history
}

func (m *Manager) Lookup(revision uint64) (Snapshot, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for i := len(m.history) - 1; i >= 0; i-- {
		if s := m.history[i]; s.Revision == revision {
			return s.clone(), nil
		}
	}
	return Snapshot{}, ErrUnknown
}

func changedSections(a, b Config) []string {
	changes := make([]string, 0, 5)
	if a.Global != b.Global {
		changes = append(changes, "global")
	}
	if a.Transfer != b.Transfer {
		changes = append(changes, "transfer")
	}
	if a.DefaultTenant != b.DefaultTenant {
		changes = append(changes, "default_tenant")
	}
	if a.WaitTimeoutMS != b.WaitTimeoutMS {
		changes = append(changes, "wait_timeout_ms")
	}
	if len(a.Tenants) != len(b.Tenants) {
		return append(changes, "tenants")
	}
	for k, v := range a.Tenants {
		if other, ok := b.Tenants[k]; !ok || other != v {
			return append(changes, "tenants")
		}
	}
	return changes
}

func (m *Manager) Preview(expected uint64, config Config) (Preview, error) {
	if err := config.Validate(); err != nil {
		return Preview{}, err
	}
	candidate, err := fingerprint(config)
	if err != nil {
		return Preview{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	current := m.current
	if current.Revision != expected {
		return Preview{}, ErrStale
	}
	return Preview{
		Expected:          expected,
		Candidate:         candidate,
		Changed:           changedSections(current.Config, config),
		WindowBytesBefore: current.Config.Transfer.WindowBytes(),
		WindowBytesAfter:  config.Transfer.WindowBytes(),
	}, nil
}

func (m *Manager) Apply(expected uint64, config Config) (Snapshot, error) {
	config = config.Clone()
	if err := config.Validate(); err != nil {
		return Snapshot{}, err
	}
	key, err := fingerprint(config)
	if err != nil {
		return Snapshot{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.current.Revision != expected {
		return Snapshot{}, ErrStale
	}
	return m.advance(config, key, 0)
}

func (m *Manager) Restore(expected, revision uint64) (Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.current.Revision != expected {
		return Snapshot{}, ErrStale
	}
	for i := len(m.history) - 1; i >= 0; i-- {
		v := m.history[i]
		if v.Revision == revision {
			return m.advance(v.Config, v.Fingerprint, revision)
		}
	}
	return Snapshot{}, ErrUnknown
}

func (m *Manager) advance(config Config, key string, restored uint64) (Snapshot, error) {
	if m.current.Revision == math.MaxUint64 {
		return Snapshot{}, ErrExhausted
	}
	updated := Snapshot{
		Revision:     m.current.Revision + 1,
		Fingerprint:  key,
		AppliedAt:    m.now().UTC(),
		RestoredFrom: restored,
		Config:       config,
	}
	if len(m.history) == m.capacity {
		copy(m.history, m.history[1:])
		m.history = m.history[:len(m.history)-1]
	}
	m.history = append(m.history, updated)
	m.current = updated
	close(m.changed)
	m.changed = make(chan struct{})
	return updated.clone(), nil
}

func DecodeRestore(raw []byte) (uint64, error) {
	var body struct {
		Revision uint64 `json:"revision"`
	}
	if err := decodeStrict(raw, &body); err != nil || body.Revision == 0 {
		return 0, fmt.Errorf("%w: supply a positive revision", ErrInvalid)
	}
	return body.Revision, nil
}

func (s Snapshot) MarshalConfig() ([]byte, error) {
	return json.MarshalIndent(s.Config, "", "  ")
}
