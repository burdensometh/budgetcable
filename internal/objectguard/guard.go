// Package objectguard coordinates online replacement of content-addressed
// object files.
//
// Every object identity is the pair (tenant, SHA-256 digest); its on-disk
// path is immutable once published except for an authorized recovery replace
// that keeps the same identity and path. Coordination is keyed by that pair,
// so recovering one artifact never serializes reads or recovery of other
// objects or tenants.
package objectguard

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

// ErrReplaced is returned by generation-fenced file handles once the object
// they were opened against has been superseded by a recovered replacement.
var ErrReplaced = errors.New("object generation was replaced during read")

// KeyName builds the internal coordination key for an object identity.
func KeyName(tenant, digest string) string {
	return tenant + "\x00" + digest
}

// Key tracks one object identity.
type Key struct {
	// commit serializes replacement commits for this identity so concurrent
	// recovery uploads cannot interleave their inspect/replace sequences.
	commit sync.Mutex

	// delivery is the commit barrier between export block flushes and the
	// recovery switch. A transfer holds a read lock across its fenced flush;
	// Replace takes the write lock while publishing the new generation, so a
	// block delivery cannot race the switch and silently commit old bytes.
	delivery sync.RWMutex

	// generation is bumped whenever a replacement is published. Handles opened
	// against an older generation fail closed on their next read.
	generation atomic.Uint64

	// watches are active transfers whose response assembly reads this object.
	watches map[*Watch]struct{}
}

// LockCommit acquires the per-identity replacement commit lock.
func (k *Key) LockCommit() { k.commit.Lock() }

// UnlockCommit releases the per-identity replacement commit lock.
func (k *Key) UnlockCommit() { k.commit.Unlock() }

// Generation reports the currently published generation.
func (k *Key) Generation() uint64 { return k.generation.Load() }

// Watch represents one active transfer watching one or more object keys.
type Watch struct {
	cancel context.CancelFunc
}

// Lease is a transfer's registration with the guard. Its context is canceled
// when any watched identity is replaced, and Check fails once a watched
// generation has moved on.
type Lease struct {
	guard    *Guard
	ctx      context.Context
	cancel   context.CancelFunc
	entries  []leaseEntry
	released atomic.Bool
}

type leaseEntry struct {
	name  string
	key   *Key
	watch *Watch
	gen   uint64
}

// Context is canceled when the lease is released or a watched object switches.
func (l *Lease) Context() context.Context { return l.ctx }

// Check fails closed if any watched object has been replaced since the lease
// was created. The HTTP delivery path calls it before writing each block so a
// switch can never commit a stale-generation block to the response.
func (l *Lease) Check() error {
	for _, entry := range l.entries {
		if entry.key.generation.Load() != entry.gen {
			return ErrReplaced
		}
	}
	return nil
}

// WithDelivery runs fn while holding the shared delivery barriers of every
// watched identity and only after confirming the lease generation is current.
// Recovery's Replace acquires the exclusive barrier for the identity while
// flipping the generation, making the guarded flush linearizable with the
// switch: either the flush commits the old generation before the switch, or
// the fence fails and the response is torn down as an explicit failure.
func (l *Lease) WithDelivery(fn func() error) error {
	if len(l.entries) == 0 {
		return fn()
	}
	for _, entry := range l.entries {
		entry.key.delivery.RLock()
	}
	defer func() {
		for i := len(l.entries) - 1; i >= 0; i-- {
			l.entries[i].key.delivery.RUnlock()
		}
	}()
	if err := l.Check(); err != nil {
		return err
	}
	return fn()
}

// Release removes the registration and cancels the lease context. It is safe
// to call more than once.
func (l *Lease) Release() {
	if !l.released.CompareAndSwap(false, true) {
		return
	}
	l.cancel()
	l.guard.mu.Lock()
	for _, entry := range l.entries {
		delete(entry.key.watches, entry.watch)
	}
	l.guard.mu.Unlock()
}

// Guard owns the coordination state for all object identities in a store.
type Guard struct {
	mu   sync.Mutex
	keys map[string]*Key
}

// New creates an empty Guard.
func New() *Guard {
	return &Guard{keys: make(map[string]*Key)}
}

// Key returns the coordination state for name, creating it on first use.
func (g *Guard) Key(name string) *Key {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.keyLocked(name)
}

func (g *Guard) keyLocked(name string) *Key {
	k := g.keys[name]
	if k == nil {
		k = &Key{watches: make(map[*Watch]struct{})}
		g.keys[name] = k
	}
	return k
}

// Generation returns the current generation for name.
func (g *Guard) Generation(name string) uint64 {
	return g.Key(name).Generation()
}

// Watch registers an active transfer against every distinct key in names.
// The returned lease is bound to ctx; a recovery Replace of any listed key
// bumps the generation, cancels the lease context and makes Check fail.
func (g *Guard) Watch(ctx context.Context, names []string) *Lease {
	if ctx == nil {
		ctx = context.Background()
	}
	watchCtx, cancel := context.WithCancel(ctx)
	lease := &Lease{guard: g, ctx: watchCtx, cancel: cancel}
	if len(names) == 0 {
		return lease
	}
	w := &Watch{cancel: cancel}

	g.mu.Lock()
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		k := g.keyLocked(name)
		k.watches[w] = struct{}{}
		lease.entries = append(lease.entries, leaseEntry{
			name:  name,
			key:   k,
			watch: w,
			gen:   k.generation.Load(),
		})
	}
	g.mu.Unlock()
	return lease
}

// Replace publishes a new generation for name and fails every transfer still
// watching the previous generation. It is called after the atomic directory
// rename that makes the verified replacement visible at the object path: new
// opens therefore read the recovered bytes, while handles and transfers that
// pinned the old bytes are fenced or canceled and fail explicitly.
//
// The exclusive delivery barrier makes the generation flip linearize against
// any block flush still in flight for the old generation.
func (g *Guard) Replace(name string) {
	g.mu.Lock()
	k := g.keyLocked(name)
	g.mu.Unlock()

	k.delivery.Lock()
	defer k.delivery.Unlock()

	g.mu.Lock()
	defer g.mu.Unlock()
	k.generation.Add(1)
	for w := range k.watches {
		w.cancel()
	}
}
