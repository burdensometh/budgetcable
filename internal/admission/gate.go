package admission

import (
	"container/list"
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"budgetcable/internal/policy"
)

var (
	ErrPaused    = errors.New("tenant is paused")
	ErrQueueFull = errors.New("admission queue is full")
	ErrTimeout   = errors.New("admission wait expired")
	ErrStopped   = errors.New("admission is closed")
	ErrRequest   = errors.New("invalid admission request")
)

type Usage struct {
	Sessions      int   `json:"sessions"`
	ReservedBytes int64 `json:"reserved_bytes"`
	Queued        int   `json:"queued"`
}

type Count struct {
	Granted   uint64 `json:"granted"`
	Finished  uint64 `json:"finished"`
	Paused    uint64 `json:"paused"`
	QueueFull uint64 `json:"queue_full"`
	TimedOut  uint64 `json:"timed_out"`
	Canceled  uint64 `json:"canceled"`
	Stopped   uint64 `json:"stopped"`
	WaitNanos uint64 `json:"wait_nanos"`
}

type TenantStatus struct {
	Tenant    string        `json:"tenant"`
	Usage     Usage         `json:"usage"`
	Limit     policy.Tenant `json:"limit"`
	OverLimit bool          `json:"over_limit"`
}

type Status struct {
	Revision  uint64         `json:"revision"`
	Total     Usage          `json:"total"`
	Limit     policy.Limits  `json:"limit"`
	OverLimit bool           `json:"over_limit"`
	Tenants   []TenantStatus `json:"tenants"`
	Count     Count          `json:"count"`
	Closed    bool           `json:"closed"`
}

type Request struct {
	Tenant string
	Size   int64
}

type Grant struct {
	Revision    uint64
	Transfer    policy.Transfer
	Reservation int64
	Wait        time.Duration
}

type Lease struct {
	gate   *Gate
	tenant string
	grant  Grant
	size   int64
	once   sync.Once
}

func (l *Lease) Grant() Grant {
	return l.grant
}

func (l *Lease) Release() {
	l.once.Do(func() { l.gate.release(l) })
}

type waiter struct {
	request Request
	ctx     context.Context
	started time.Time
	element *list.Element
	result  *Lease
	err     error
	ready   chan struct{}
}

type Gate struct {
	mu      sync.Mutex
	manager *policy.Manager
	total   Usage
	tenants map[string]Usage
	queue   *list.List
	count   Count
	active  map[*Lease]struct{}
	closed  bool
}

func New(manager *policy.Manager) *Gate {
	return &Gate{
		manager: manager,
		tenants: make(map[string]Usage),
		queue:   list.New(),
		active:  make(map[*Lease]struct{}),
	}
}

func reservation(size int64, t policy.Transfer) int64 {
	// Slots include the chunk currently being written, not just waiting chunks.
	return min(size, t.WindowBytes())
}

func permits(u Usage, lim policy.Limits, n int64) bool {
	return u.Sessions < lim.Sessions && n <= lim.Bytes-u.ReservedBytes
}

func exceeded(u Usage, lim policy.Limits) bool {
	return u.Sessions > lim.Sessions || u.ReservedBytes > lim.Bytes || u.Queued > lim.Queued
}

func (g *Gate) putUsage(tenant string, usage Usage) {
	if usage == (Usage{}) {
		delete(g.tenants, tenant)
		return
	}
	g.tenants[tenant] = usage
}

func (g *Gate) grant(request Request, s policy.Snapshot, now time.Time, started time.Time) *Lease {
	t := s.Config.Transfer
	n := reservation(request.Size, t)
	u := g.tenants[request.Tenant]
	u.Sessions++
	u.ReservedBytes += n
	g.putUsage(request.Tenant, u)
	g.total.Sessions++
	g.total.ReservedBytes += n
	g.count.Granted++
	wait := now.Sub(started)
	g.count.WaitNanos += uint64(wait)
	lease := &Lease{
		gate:   g,
		tenant: request.Tenant,
		grant:  Grant{Revision: s.Revision, Transfer: t, Reservation: n, Wait: wait},
		size:   request.Size,
	}
	g.active[lease] = struct{}{}
	return lease
}

func (g *Gate) remove(w *waiter) {
	g.queue.Remove(w.element)
	w.element = nil
	g.total.Queued--
	u := g.tenants[w.request.Tenant]
	u.Queued--
	g.putUsage(w.request.Tenant, u)
}

func (g *Gate) reject(w *waiter, err error) {
	g.remove(w)
	w.err = err
	g.recordRejection(err)
	close(w.ready)
}

func (g *Gate) recordRejection(err error) {
	switch {
	case errors.Is(err, ErrStopped):
		g.count.Stopped++
	case errors.Is(err, ErrPaused):
		g.count.Paused++
	case errors.Is(err, ErrTimeout):
		g.count.TimedOut++
	case errors.Is(err, ErrQueueFull):
		g.count.QueueFull++
	default:
		g.count.Canceled++
	}
}

func contextError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return ErrTimeout
		}
		return err
	}
	return nil
}

func (g *Gate) drain(s policy.Snapshot) {
	blocked := make(map[string]bool)
	now := time.Now()
	for e := g.queue.Front(); e != nil; {
		w := e.Value.(*waiter)
		e = e.Next()
		if g.closed {
			g.reject(w, ErrStopped)
			continue
		}
		if err := contextError(w.ctx); err != nil {
			g.reject(w, err)
			continue
		}
		tenant := w.request.Tenant
		lim := s.Config.ForTenant(tenant)
		if lim.Paused {
			g.reject(w, ErrPaused)
			continue
		}
		if blocked[tenant] {
			continue
		}
		n := reservation(w.request.Size, s.Config.Transfer)
		if !permits(g.total, s.Config.Global, n) || !permits(g.tenants[tenant], lim.Limits, n) {
			blocked[tenant] = true
			continue
		}
		g.remove(w)
		w.result = g.grant(w.request, s, now, w.started)
		close(w.ready)
	}
}

func (g *Gate) Acquire(ctx context.Context, request Request) (*Lease, error) {
	if request.Tenant == "" || request.Size <= 0 {
		return nil, ErrRequest
	}
	begin := time.Now()
	g.mu.Lock()
	current, change := g.manager.Watch()
	g.drain(current)
	lim := current.Config.ForTenant(request.Tenant)
	u := g.tenants[request.Tenant]
	var refused error
	switch {
	case g.closed:
		refused = ErrStopped
	case lim.Paused:
		refused = ErrPaused
	default:
		refused = contextError(ctx)
	}
	if refused != nil {
		g.recordRejection(refused)
		g.mu.Unlock()
		return nil, refused
	}
	reserve := reservation(request.Size, current.Config.Transfer)
	if u.Queued == 0 && permits(u, lim.Limits, reserve) && permits(g.total, current.Config.Global, reserve) {
		granted := g.grant(request, current, begin, begin)
		g.mu.Unlock()
		return granted, nil
	}
	if g.total.Queued >= current.Config.Global.Queued || u.Queued >= lim.Queued {
		g.recordRejection(ErrQueueFull)
		g.mu.Unlock()
		return nil, ErrQueueFull
	}
	ctx, cancel := context.WithTimeout(ctx, current.Config.WaitTimeout())
	defer cancel()
	w := &waiter{request: request, ctx: ctx, started: begin, ready: make(chan struct{})}
	w.element = g.queue.PushBack(w)
	u.Queued++
	g.putUsage(request.Tenant, u)
	g.total.Queued++
	g.mu.Unlock()

	for {
		select {
		case <-change:
			g.mu.Lock()
			next, watch := g.manager.Watch()
			change = watch
			g.drain(next)
			g.mu.Unlock()
		case <-w.ready:
			if err := contextError(ctx); w.result != nil && err != nil {
				w.result.Release()
				return nil, err
			}
			return w.result, w.err
		case <-ctx.Done():
			g.mu.Lock()
			if w.element != nil {
				g.reject(w, contextError(ctx))
			}
			granted := w.result
			rejected := w.err
			g.mu.Unlock()
			if granted != nil {
				granted.Release()
				return nil, contextError(ctx)
			}
			return nil, rejected
		}
	}
}

func (g *Gate) release(lease *Lease) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, ok := g.active[lease]; !ok {
		return
	}
	delete(g.active, lease)
	amount := lease.grant.Reservation
	u := g.tenants[lease.tenant]
	u.Sessions--
	u.ReservedBytes -= amount
	g.putUsage(lease.tenant, u)
	g.total.Sessions--
	g.total.ReservedBytes -= amount
	g.count.Finished++
	g.drain(g.manager.Current())
}

// rereserve recomputes every active lease against the current transfer
// window. Leases keep their original request size so a later shrink can
// tighten the reservation again; reservations only ever move with the
// window, never with tenant byte limits.
func (g *Gate) rereserve(s policy.Snapshot) {
	t := s.Config.Transfer
	for lease := range g.active {
		current := lease.grant.Reservation
		updated := reservation(lease.size, t)
		if updated == current {
			continue
		}
		delta := updated - current
		u := g.tenants[lease.tenant]
		u.ReservedBytes += delta
		g.putUsage(lease.tenant, u)
		g.total.ReservedBytes += delta
		lease.grant.Reservation = updated
	}
}

func (g *Gate) Reevaluate() {
	g.mu.Lock()
	defer g.mu.Unlock()
	current := g.manager.Current()
	g.rereserve(current)
	g.drain(current)
}

func (g *Gate) Close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closed = true
	g.drain(g.manager.Current())
}

func (g *Gate) Status() Status {
	g.mu.Lock()
	defer g.mu.Unlock()
	s := g.manager.Current()
	status := Status{
		Revision:  s.Revision,
		Total:     g.total,
		Limit:     s.Config.Global,
		Count:     g.count,
		Closed:    g.closed,
		OverLimit: exceeded(g.total, s.Config.Global),
		Tenants:   make([]TenantStatus, 0, len(g.tenants)),
	}
	for name, u := range g.tenants {
		lim := s.Config.ForTenant(name)
		status.Tenants = append(status.Tenants, TenantStatus{
			Tenant: name, Usage: u, Limit: lim, OverLimit: exceeded(u, lim.Limits),
		})
	}
	sort.Slice(status.Tenants, func(i, j int) bool { return status.Tenants[i].Tenant < status.Tenants[j].Tenant })
	return status
}
