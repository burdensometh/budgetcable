// Package throttle enforces per-tenant aggregate delivery budgets.
//
// A Registry keeps one token bucket per tenant. Every active export connection
// of a tenant draws from the same bucket before writing, so the combined
// throughput of all of that tenant's connections is bounded. Rates are part of
// the revisioned policy and can be retuned while transfers are in flight; the
// bucket is updated in place, so the process and the established TCP
// connections keep running.
package throttle

import (
	"context"
	"sync"
	"time"
)

// wakeBound caps how long a waiter sleeps before re-checking the bucket, so a
// rate raised while a transfer is blocked takes effect promptly.
const wakeBound = 100 * time.Millisecond

// bucket is a continuous-refill token bucket. One burst capacity equal to the
// configured rate is banked, allowing at most one rate-period of bytes to
// arrive inside any sliding one-second interval once the bucket is full.
type bucket struct {
	mu      sync.Mutex
	rate    int64 // tokens per second; zero means unlimited
	tokens  float64
	last    time.Time
	now     func() time.Time
	started bool
}

func newBucket(rate int64, now func() time.Time) *bucket {
	return &bucket{rate: rate, now: now}
}

// update retunes the rate without resetting the transfer's time budget. The
// current token balance, expressed in seconds of delivery at the old rate, is
// re-expressed at the new rate so an in-flight waiter immediately experiences
// the new speed. Banked surplus is still capped at one new rate-period, which
// also prevents a prior surplus becoming an oversized burst after tightening.
func (b *bucket) update(rate int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refill()
	old := b.rate
	b.rate = rate
	if rate == 0 {
		b.tokens = 0
		b.started = false
		return
	}
	if !b.started {
		b.tokens = float64(rate)
		b.last = b.now()
		b.started = true
		return
	}
	if old > 0 {
		// Preserve the balance as a fraction of a rate-period, then apply it
		// at the new rate. The cap at rate limits the post-change burst.
		seconds := b.tokens / float64(old)
		b.tokens = min(float64(rate), max(0, seconds*float64(rate)))
	} else {
		b.tokens = min(b.tokens, float64(rate))
	}
}

func (b *bucket) refill() {
	if b.rate == 0 || !b.started {
		return
	}
	now := b.now()
	elapsed := now.Sub(b.last).Seconds()
	if elapsed <= 0 {
		return
	}
	b.tokens = min(float64(b.rate), b.tokens+elapsed*float64(b.rate))
	b.last = now
}

// reserve records that n tokens will be consumed and returns how long to wait
// before they are available. A non-positive delay means they are ready now.
// The deduction happens once; callers use deficit to re-check after waiting.
func (b *bucket) reserve(n int64) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.rate == 0 {
		return 0
	}
	if !b.started {
		b.tokens = float64(b.rate)
		b.last = b.now()
		b.started = true
	}
	b.refill()
	b.tokens -= float64(n)
	return b.deficitLocked()
}

// deficit recomputes the remaining wait after time has passed. Refill adds
// tokens for elapsed time but does not re-charge the original request, so the
// debt shrinks rather than compounding.
func (b *bucket) deficit() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.rate == 0 {
		return 0
	}
	b.refill()
	return b.deficitLocked()
}

func (b *bucket) deficitLocked() time.Duration {
	if b.tokens >= 0 {
		return 0
	}
	wait := (-b.tokens / float64(b.rate)) * float64(time.Second)
	return time.Duration(wait)
}

// Registry owns the live bucket for each tenant and mirrors the rates from the
// current policy revision.
type Registry struct {
	mu      sync.RWMutex
	rates   map[string]int64
	buckets map[string]*bucket
	now     func() time.Time
	sleep   func(ctx context.Context, d time.Duration) error
}

// defaultSleep bounds how long a waiter sleeps between bucket re-checks, so a
// rate raised while a transfer is blocked takes effect promptly even though
// the computed debt may be much larger.
func defaultSleep(ctx context.Context, d time.Duration) error {
	d = min(d, wakeBound)
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func NewRegistry() *Registry {
	return &Registry{
		rates:   make(map[string]int64),
		buckets: make(map[string]*bucket),
		now:     time.Now,
		sleep:   defaultSleep,
	}
}

// withClock replaces the time source and waiting function. It is intended for
// deterministic tests.
func (r *Registry) withClock(now func() time.Time, sleep func(context.Context, time.Duration) error) *Registry {
	r.now = now
	r.sleep = sleep
	return r
}

// Configure replaces the configured rates. Existing buckets keep their
// accounting and are retuned in place; tenants absent from the config fall
// back to the default rate, stored under the empty-name key.
func (r *Registry) Configure(defaultRate int64, tenants map[string]int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	next := make(map[string]int64, len(tenants)+1)
	next[""] = defaultRate
	for name, rate := range tenants {
		next[name] = rate
	}
	r.rates = next
	configured := func(name string) int64 {
		if rate, ok := tenants[name]; ok {
			return rate
		}
		return defaultRate
	}
	for name, b := range r.buckets {
		b.update(configured(name))
	}
}

func (r *Registry) rateFor(tenant string) int64 {
	if rate, ok := r.rates[tenant]; ok {
		return rate
	}
	return r.rates[""]
}

// resetBucket clears a tenant's accumulated token surplus and marks the
// bucket unstarted, so its next reservation re-anchors to the current time and
// banks exactly one fresh burst. It is intended for deterministic tests.
func (r *Registry) resetBucket(tenant string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if b := r.buckets[tenant]; b != nil {
		b.mu.Lock()
		b.tokens = 0
		b.started = false
		b.mu.Unlock()
	}
}

// Wait blocks until n bytes are chargeable against the tenant's aggregate
// budget, or ctx ends. Unlimited tenants (rate zero) return immediately.
func (r *Registry) Wait(ctx context.Context, tenant string, n int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if n <= 0 {
		return nil
	}
	r.mu.RLock()
	rate := r.rateFor(tenant)
	b := r.buckets[tenant]
	r.mu.RUnlock()
	if rate == 0 && b == nil {
		return nil
	}

	r.mu.Lock()
	if rate = r.rateFor(tenant); rate == 0 {
		if b != nil {
			b.update(0)
		}
		r.mu.Unlock()
		return nil
	}
	if b == nil {
		b = newBucket(rate, r.now)
		r.buckets[tenant] = b
	}
	r.mu.Unlock()

	delay := b.reserve(n) // deduct once; subsequent checks only refill
	for delay > 0 {
		if err := r.sleep(ctx, delay); err != nil {
			return err
		}
		delay = b.deficit()
	}
	return nil
}
