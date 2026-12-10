package observe

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"time"

	"budgetcable/internal/cursor"
)

type State string

const (
	Waiting          State = "waiting"
	Streaming        State = "streaming"
	Complete         State = "complete"
	Rejected         State = "rejected"
	Canceled         State = "canceled"
	SourceError      State = "source_error"
	DestinationError State = "destination_error"
)

var (
	ErrCapacity = errors.New("session registry at capacity")
	ErrMissing  = errors.New("session does not exist")
	ErrFilter   = errors.New("invalid session filter")
	ErrSession  = errors.New("invalid session request")
)

type Request struct {
	Tenant     string      `json:"tenant"`
	Plan       string      `json:"plan"`
	Identity   string      `json:"identity"`
	Connection string      `json:"connection"`
	Range      cursor.Span `json:"range"`
}

type Counters struct {
	Read        int64  `json:"read_bytes"`
	ReadOps     uint64 `json:"read_ops"`
	ObjectOpens uint64 `json:"object_opens"`
	Written     int64  `json:"written_bytes"`
	WriteOps    uint64 `json:"write_ops"`
	Flushes     uint64 `json:"flushes"`
	Buffered    int64  `json:"buffered_bytes"`
	Peak        int64  `json:"peak_buffered_bytes"`
}

type Session struct {
	ID       string `json:"id"`
	Sequence uint64 `json:"sequence"`
	Request
	State           State     `json:"state"`
	Revision        uint64    `json:"revision,omitempty"`
	ReservedBytes   int64     `json:"reserved_bytes,omitempty"`
	Started         time.Time `json:"started"`
	Granted         time.Time `json:"granted,omitempty"`
	Updated         time.Time `json:"updated"`
	Finished        time.Time `json:"finished,omitempty"`
	Reason          string    `json:"reason,omitempty"`
	CompletionOrder uint64    `json:"completion_order,omitempty"`
	Counters
}

type Filter struct {
	Tenant string
	State  State
	Limit  int
	After  uint64
}

type Sessions struct {
	Entries      []Session `json:"entries"`
	Next         uint64    `json:"next,omitempty"`
	Latest       uint64    `json:"latest"`
	HistoryDrops uint64    `json:"history_drops"`
}

// Completion is one terminal session ordered by when it finished rather than
// by when it began. Order is a process-wide monotonic position in the
// completion stream and is stable for the life of the record, so a reader can
// resume from a previously returned order without losing late finishes.
type Completion struct {
	Order   uint64  `json:"order"`
	Session Session `json:"session"`
}

// Gap names a range of completion positions that can no longer be read because
// the bounded history overwrote them.
type Gap struct {
	From uint64 `json:"from"`
	To   uint64 `json:"to"`
}

// Completions is one resumable page of the completion stream. Retrying the
// same after cursor returns the same page while the window still covers it.
type Completions struct {
	Entries      []Completion `json:"entries"`
	Next         uint64       `json:"next,omitempty"`
	Latest       uint64       `json:"latest"`
	Oldest       uint64       `json:"oldest"`
	HistoryDrops uint64       `json:"history_drops"`
	Gap          *Gap         `json:"gap,omitempty"`
}

// CompletionFilter selects a resumable slice of the completion stream.
type CompletionFilter struct {
	Tenant string
	State  State
	Limit  int
	After  uint64
}

type Totals struct {
	Started           uint64 `json:"started"`
	Granted           uint64 `json:"granted"`
	Complete          uint64 `json:"complete"`
	Rejected          uint64 `json:"rejected"`
	Canceled          uint64 `json:"canceled"`
	SourceErrors      uint64 `json:"source_errors"`
	DestinationErrors uint64 `json:"destination_errors"`
	WrittenBytes      int64  `json:"written_bytes"`
	ReadBytes         int64  `json:"read_bytes"`
	ReadOps           uint64 `json:"read_ops"`
	ObjectOpens       uint64 `json:"object_opens"`
	WriteOps          uint64 `json:"write_ops"`
	Flushes           uint64 `json:"flushes"`
	HistoryDrops      uint64 `json:"history_drops"`
}

type Summary struct {
	Totals
	Active        int    `json:"active"`
	Waiting       int    `json:"waiting"`
	Streaming     int    `json:"streaming"`
	BufferedBytes int64  `json:"buffered_bytes"`
	LastSequence  uint64 `json:"last_sequence"`
	HistorySize   int    `json:"history_size"`
}

type Registry struct {
	mu           sync.RWMutex
	run          string
	next         uint64
	nextOrder    uint64
	oldestOrder  uint64
	capActive    int
	active       map[string]*Session
	history      []Session
	historyIndex map[string]int
	nextHistory  int
	latest       Totals
	now          func() time.Time
}

func NewRegistry(activeLimit, historyLimit int) (*Registry, error) {
	if activeLimit < 1 || activeLimit > 16000 || historyLimit < 1 || historyLimit > 64000 {
		return nil, ErrCapacity
	}
	var id [8]byte
	if _, err := rand.Read(id[:]); err != nil {
		return nil, err
	}
	return &Registry{
		run:          hex.EncodeToString(id[:]),
		capActive:    activeLimit,
		active:       make(map[string]*Session),
		history:      make([]Session, historyLimit),
		historyIndex: make(map[string]int),
		now:          time.Now,
	}, nil
}

func (r *Registry) RunID() string {
	return r.run
}

type Handle struct {
	registry *Registry
	id       string
}

func (h Handle) ID() string {
	return h.id
}

func (v Request) valid() bool {
	return v.Tenant != "" && v.Plan != "" && v.Identity != "" &&
		v.Range.Start >= 0 && v.Range.End > v.Range.Start
}

func (r *Registry) Begin(v Request) (Handle, error) {
	if !v.valid() {
		return Handle{}, ErrSession
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.active) >= r.capActive {
		return Handle{}, ErrCapacity
	}
	if r.next == ^uint64(0) {
		return Handle{}, ErrCapacity
	}
	r.next++
	now := r.now().UTC()
	id := r.run + "-" + strconv.FormatUint(r.next, 36)
	r.active[id] = &Session{
		ID:       id,
		Sequence: r.next,
		Request:  v,
		State:    Waiting,
		Started:  now,
		Updated:  now,
	}
	r.latest.Started++
	return Handle{registry: r, id: id}, nil
}

func (h Handle) Grant(revision uint64, bytes int64) {
	r := h.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	e := r.active[h.id]
	if e == nil || e.State != Waiting {
		return
	}
	t := r.now().UTC()
	e.State = Streaming
	e.Revision = revision
	e.ReservedBytes = bytes
	e.Granted = t
	e.Updated = t
	r.latest.Granted++
}

func (h Handle) Read(n int, stats cursor.Stats) {
	h.change(func(v *Session) {
		v.Read = stats.Bytes
		v.ReadOps = stats.ReadOps
		v.ObjectOpens = stats.ObjectOpens
		v.Buffered += int64(n)
		v.Peak = max(v.Peak, v.Buffered)
	})
}

func (h Handle) Write(n int, freed int) {
	h.change(func(v *Session) {
		v.Written += int64(n)
		v.WriteOps++
		v.Buffered = max(0, v.Buffered-int64(freed))
	})
}

func (h Handle) Flush() {
	h.change(func(v *Session) { v.Flushes++ })
}

func (h Handle) change(fn func(*Session)) {
	r := h.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	if s := r.active[h.id]; s != nil && s.State == Streaming {
		fn(s)
		s.Updated = r.now().UTC()
	}
}

func (h Handle) Finish(state State, reason string) {
	r := h.registry
	r.mu.Lock()
	defer r.mu.Unlock()
	target := r.active[h.id]
	if target == nil {
		return
	}
	switch state {
	case Complete:
		if target.State != Streaming || target.Written != target.Range.Length() {
			state = DestinationError
			reason = "short_transfer"
		}
	case Rejected, Canceled, SourceError, DestinationError:
	default:
		state = DestinationError
		reason = "unexpected_terminal_state"
	}
	now := r.now().UTC()
	target.State = state
	target.Reason = reason
	target.Updated = now
	target.Finished = now
	target.Buffered = 0
	delete(r.active, h.id)
	r.retain(*target)
	r.addTotals(*target)
}

func (r *Registry) retain(v Session) {
	idx := r.nextHistory
	if removed := r.history[idx].ID; removed != "" {
		delete(r.historyIndex, removed)
		r.latest.HistoryDrops++
		r.oldestOrder = r.history[idx].CompletionOrder + 1
	}
	r.nextOrder++
	v.CompletionOrder = r.nextOrder
	if r.oldestOrder == 0 {
		r.oldestOrder = r.nextOrder
	}
	r.history[idx] = v
	r.historyIndex[v.ID] = idx
	r.nextHistory = (idx + 1) % len(r.history)
}

func (r *Registry) addTotals(s Session) {
	switch s.State {
	case Complete:
		r.latest.Complete++
	case Rejected:
		r.latest.Rejected++
	case Canceled:
		r.latest.Canceled++
	case SourceError:
		r.latest.SourceErrors++
	case DestinationError:
		r.latest.DestinationErrors++
	}
	r.latest.WrittenBytes += s.Written
	r.latest.ReadBytes += s.Read
	r.latest.ReadOps += s.ReadOps
	r.latest.ObjectOpens += s.ObjectOpens
	r.latest.WriteOps += s.WriteOps
	r.latest.Flushes += s.Flushes
}

func (r *Registry) Get(tenant, id string) (Session, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if v := r.active[id]; v != nil {
		if tenant == "" || v.Tenant == tenant {
			return *v, nil
		}
		return Session{}, ErrMissing
	}
	if idx, found := r.historyIndex[id]; found {
		v := r.history[idx]
		if tenant == "" || v.Tenant == tenant {
			return v, nil
		}
	}
	return Session{}, ErrMissing
}

func MatchState(raw string) (State, error) {
	switch v := State(raw); v {
	case "", Waiting, Streaming, Complete, Rejected, Canceled, SourceError, DestinationError:
		return v, nil
	default:
		return "", fmt.Errorf("%w: state", ErrFilter)
	}
}

func (r *Registry) List(filter Filter) (Sessions, error) {
	if filter.Limit < 1 || filter.Limit > 500 {
		return Sessions{}, fmt.Errorf("%w: limit", ErrFilter)
	}
	r.mu.RLock()
	items := make([]Session, 0, len(r.active)+len(r.historyIndex))
	match := func(s Session) bool {
		return s.Sequence > filter.After && (filter.Tenant == "" || s.Tenant == filter.Tenant) &&
			(filter.State == "" || s.State == filter.State)
	}
	for _, s := range r.active {
		if match(*s) {
			items = append(items, *s)
		}
	}
	for _, idx := range r.historyIndex {
		s := r.history[idx]
		if match(s) {
			items = append(items, s)
		}
	}
	sequence, drops := r.next, r.latest.HistoryDrops
	r.mu.RUnlock()
	sort.Slice(items, func(i, j int) bool { return items[i].Sequence < items[j].Sequence })
	result := Sessions{Entries: items, Latest: sequence, HistoryDrops: drops}
	if len(items) > filter.Limit {
		result.Entries = items[:filter.Limit]
		result.Next = result.Entries[len(result.Entries)-1].Sequence
	}
	return result, nil
}

// Completions returns terminal sessions in finish order, resumable through the
// completion order cursor. The retained ring is walked oldest to newest, so
// small pages collect every finish in the order it happened regardless of the
// sessions' start order. A cursor behind the retained window yields a Gap that
// names the lost positions; the same cursor otherwise returns the same page.
func (r *Registry) Completions(filter CompletionFilter) (Completions, error) {
	if filter.Limit < 1 || filter.Limit > 500 {
		return Completions{}, fmt.Errorf("%w: limit", ErrFilter)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := Completions{
		Latest:       r.nextOrder,
		Oldest:       r.oldestOrder,
		HistoryDrops: r.latest.HistoryDrops,
	}
	// A gap only concerns a reader that previously held a cursor; a fresh
	// reader (after == 0) starts at the current window and relies on
	// history_drops plus oldest to learn that earlier records were not retained.
	if r.nextOrder > 0 && filter.After > 0 && filter.After+1 < r.oldestOrder {
		result.Gap = &Gap{From: filter.After + 1, To: r.oldestOrder - 1}
	}
	if r.nextOrder == 0 {
		result.Entries = []Completion{}
		return result, nil
	}
	entries := make([]Completion, 0, min(filter.Limit, len(r.historyIndex)))
	for i := 0; i < len(r.history) && len(entries) < filter.Limit; i++ {
		s := r.history[(r.nextHistory+i)%len(r.history)]
		if s.CompletionOrder <= filter.After {
			continue
		}
		if filter.Tenant != "" && s.Tenant != filter.Tenant {
			continue
		}
		if filter.State != "" && s.State != filter.State {
			continue
		}
		entries = append(entries, Completion{Order: s.CompletionOrder, Session: s})
	}
	result.Entries = entries
	// A nonempty page always yields a resumable cursor; an empty page means the
	// caller is current and the next poll reuses the same cursor.
	if len(entries) > 0 {
		result.Next = entries[len(entries)-1].Order
	}
	return result, nil
}

func (r *Registry) Summary() Summary {
	r.mu.RLock()
	defer r.mu.RUnlock()
	summary := Summary{
		Totals:       r.latest,
		Active:       len(r.active),
		HistorySize:  len(r.historyIndex),
		LastSequence: r.next,
	}
	for _, s := range r.active {
		if s.State == Waiting {
			summary.Waiting++
		} else {
			summary.Streaming++
		}
		summary.BufferedBytes += s.Buffered
	}
	return summary
}
