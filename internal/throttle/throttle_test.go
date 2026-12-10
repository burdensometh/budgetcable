package throttle

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// fakeClock is a manually advanced clock. Sleepers wait on a condition
// variable while it holds the clock lock; because Cond.Wait atomically
// releases the lock and parks, every advance's Broadcast reaches every parked
// sleeper, so no wakeup can be lost. No real timers are involved.
type fakeClock struct {
	mu      sync.Mutex
	cv      *sync.Cond
	t       time.Time
	waiters int
	arrived chan struct{} // receives one value whenever a sleeper parks
}

func newFakeClock() *fakeClock {
	c := &fakeClock{t: time.Unix(100, 0), arrived: make(chan struct{}, 16)}
	c.cv = sync.NewCond(&c.mu)
	return c
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

// advance moves the clock and releases every parked sleeper.
func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.cv.Broadcast()
	c.mu.Unlock()
}

// untilWaiters blocks until n sleepers are parked. It first checks for
// sleepers that may already be parked, so a non-blocking wait cannot trip it.
func (c *fakeClock) untilWaiters(n int) {
	c.mu.Lock()
	if c.waiters >= n {
		c.mu.Unlock()
		return
	}
	c.mu.Unlock()
	for i := 0; i < n; i++ {
		select {
		case <-c.arrived:
		case <-time.After(5 * time.Second):
			panic("fakeClock: waiter never parked")
		}
	}
}

// sleep parks for one wakeBound-sized segment (or the remaining debt, if
// shorter). Returning after each segment mirrors the production timer, whose
// Wait loop recomputes the deficit and re-issues a short sleep, so a policy
// change applied while parked is re-checked at the same cadence.
func (c *fakeClock) sleep(ctx context.Context, d time.Duration) error {
	segment := min(wakeBound, d)
	deadline := c.now().Add(segment)
	stop := context.AfterFunc(ctx, func() {
		c.mu.Lock()
		c.cv.Broadcast()
		c.mu.Unlock()
	})
	defer stop()
	c.mu.Lock()
	c.waiters++
	select {
	case c.arrived <- struct{}{}:
	default:
	}
	defer func() {
		c.waiters--
		c.mu.Unlock()
	}()
	for c.t.Before(deadline) {
		if err := ctx.Err(); err != nil {
			return err
		}
		c.cv.Wait() // atomically unlocks, parks, and relocks on wake
	}
	return ctx.Err()
}

// advanceUntil advances the clock in small steps until done reports success,
// then returns how much fake time elapsed. Stepping mirrors a real timer
// rechecking the bucket and absorbs floating-point residue at the boundary.
func (c *fakeClock) advanceUntil(done <-chan error, total time.Duration) (time.Duration, error) {
	start := c.t
	step := 5 * time.Millisecond
	budget := total + total/2 + step // tolerate a couple of extra rechecks
	deadline := start.Add(budget)
	for {
		select {
		case err := <-done:
			return c.t.Sub(start), err
		default:
		}
		c.advance(step)
		if c.t.After(deadline) {
			select {
			case err := <-done:
				return c.t.Sub(start), err
			case <-time.After(time.Second):
				return c.t.Sub(start), errors.New("waiter never finished within the fake-time budget")
			}
		}
	}
}

func newTestRegistry() (*Registry, *fakeClock) {
	clock := newFakeClock()
	r := NewRegistry().withClock(clock.now, clock.sleep)
	return r, clock
}

// TestUnlimitedReturnsImmediately covers a tenant without a configured rate.
func TestUnlimitedReturnsImmediately(t *testing.T) {
	r, _ := newTestRegistry()
	r.Configure(0, nil)
	ctx := context.Background()
	for i := 0; i < 100; i++ {
		if err := r.Wait(ctx, "alpha", 1<<20); err != nil {
			t.Fatalf("unlimited wait: %v", err)
		}
	}
}

// TestInitialBurstAndSustainedRate allows one rate-period of bytes up front,
// then charges the sustained rate for everything beyond the burst.
func TestInitialBurstAndSustainedRate(t *testing.T) {
	r, clock := newTestRegistry()
	const rate int64 = 4 << 20 // 4 MiB/s
	r.Configure(0, map[string]int64{"alpha": rate})
	ctx := context.Background()

	if err := r.Wait(ctx, "alpha", rate); err != nil { // banked burst
		t.Fatalf("burst: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- r.Wait(ctx, "alpha", rate) }()
	clock.untilWaiters(1)
	elapsed, err := clock.advanceUntil(done, time.Second)
	if err != nil {
		t.Fatalf("sustained wait: %v", err)
	}
	if elapsed < time.Second {
		t.Fatalf("debt cleared too fast: %s", elapsed)
	}
}

// TestAggregateSharing verifies that many callers draw from one bucket, so
// their combined consumption is bounded by the single tenant rate.
func TestAggregateSharing(t *testing.T) {
	r, clock := newTestRegistry()
	const rate int64 = 4 << 20
	r.Configure(0, map[string]int64{"alpha": rate})
	ctx := context.Background()

	var spent int64 // spend the banked burst through many small reservations
	for spent < rate {
		step := min(int64(256<<10), rate-spent)
		if err := r.Wait(ctx, "alpha", step); err != nil {
			t.Fatalf("share: %v", err)
		}
		spent += step
	}
	clock.advance(250 * time.Millisecond) // refill budget: at most 1 MiB
	if err := r.Wait(ctx, "alpha", 1<<20); err != nil {
		t.Fatalf("quarter-second refill: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- r.Wait(ctx, "alpha", 1<<20) }()
	clock.untilWaiters(1)
	elapsed, err := clock.advanceUntil(done, 250*time.Millisecond) // next 1 MiB costs ~250 ms
	if err != nil {
		t.Fatalf("debt wait: %v", err)
	}
	if elapsed < 250*time.Millisecond {
		t.Fatalf("aggregate budget leaked: waited %s", elapsed)
	}
}

// TestRaiseRateUnblocksWaiter mirrors raising the budget mid-transfer: a
// waiter blocked on the old small rate clears once the higher rate applies,
// in far less fake time than the old rate required.
func TestRaiseRateUnblocksWaiter(t *testing.T) {
	r, clock := newTestRegistry()
	const low, high int64 = 1 << 20, 12 << 20
	r.Configure(0, map[string]int64{"alpha": low})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := r.Wait(ctx, "alpha", low); err != nil { // exhaust the 1 MiB burst
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() { waited <- r.Wait(ctx, "alpha", low) }()
	clock.untilWaiters(1)

	r.Configure(0, map[string]int64{"alpha": high})
	// The old rate needed a full second; the raised rate clears the debt in
	// roughly 83 ms, so a 500 ms fake-time budget must release the waiter.
	elapsed, err := clock.advanceUntil(waited, 500*time.Millisecond)
	if err != nil {
		t.Fatalf("raised rate should release the waiter: %v", err)
	}
	if elapsed >= time.Second {
		t.Fatalf("raise did not shorten the wait: %s", elapsed)
	}
}

// TestLowerRateCapsBurst ensures surplus tokens banked under a generous rate
// cannot be spent as an oversized burst after the budget is tightened.
func TestLowerRateCapsBurst(t *testing.T) {
	r, clock := newTestRegistry()
	const high, low int64 = 12 << 20, 4 << 20
	r.Configure(0, map[string]int64{"alpha": high})
	ctx := context.Background()
	if err := r.Wait(ctx, "alpha", 1); err != nil { // prime the bucket
		t.Fatal(err)
	}
	clock.advance(2 * time.Second)
	r.Configure(0, map[string]int64{"alpha": low})

	if err := r.Wait(ctx, "alpha", low); err != nil { // at most the new 4 MiB burst
		t.Fatalf("capped burst: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- r.Wait(ctx, "alpha", low) }()
	clock.untilWaiters(1)
	elapsed, err := clock.advanceUntil(done, time.Second) // another 4 MiB is ~1 s of debt
	if err != nil {
		t.Fatalf("debt: %v", err)
	}
	if elapsed < time.Second {
		t.Fatalf("tightened budget leaked a burst: %s", elapsed)
	}
}

// TestDefaultTenantRate applies to tenants without an explicit override.
func TestDefaultTenantRate(t *testing.T) {
	r, clock := newTestRegistry()
	const rate int64 = 2 << 20
	r.Configure(rate, map[string]int64{"alpha": 0}) // alpha unlimited, bravo default
	ctx := context.Background()
	if err := r.Wait(ctx, "alpha", 10*rate); err != nil {
		t.Fatalf("override should stay unlimited: %v", err)
	}
	// Drain the default tenant's banked burst, then any further byte is debt.
	if err := r.Wait(ctx, "bravo", rate); err != nil {
		t.Fatalf("default burst: %v", err)
	}
	r.resetBucket("bravo")
	if err := r.Wait(ctx, "bravo", rate); err != nil { // spend the fresh burst
		t.Fatalf("fresh burst: %v", err)
	}
	done := make(chan error, 1)
	go func() { done <- r.Wait(ctx, "bravo", rate) }()
	clock.untilWaiters(1)
	elapsed, err := clock.advanceUntil(done, time.Second)
	if err != nil {
		t.Fatalf("default debt: %v", err)
	}
	if elapsed < time.Second {
		t.Fatalf("default tenant budget leaked: %s", elapsed)
	}
}

func TestWaitHonorsContext(t *testing.T) {
	r, clock := newTestRegistry()
	const rate int64 = 1 << 20
	r.Configure(0, map[string]int64{"alpha": rate})
	ctx, cancel := context.WithCancel(context.Background())
	if err := r.Wait(ctx, "alpha", rate); err != nil {
		t.Fatal(err)
	}
	blocked := make(chan error, 1)
	go func() { blocked <- r.Wait(ctx, "alpha", rate) }()
	clock.untilWaiters(1)
	cancel()
	select {
	case err := <-blocked:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("want context.Canceled, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled context did not release the waiter")
	}
}
