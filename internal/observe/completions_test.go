package observe

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"budgetcable/internal/cursor"
)

func cursorSpan(length int64) cursor.Span {
	return cursor.Span{Start: 0, End: length}
}

func newTestRegistry(t *testing.T, active, history int) *Registry {
	t.Helper()
	r, err := NewRegistry(active, history)
	if err != nil {
		t.Fatalf("registry: %v", err)
	}
	clock := int64(0)
	r.now = func() (at time.Time) {
		clock++
		return time.Unix(clock, 0).UTC()
	}
	return r
}

func beginFor(t *testing.T, r *Registry, tenant string) Handle {
	t.Helper()
	h, err := r.Begin(Request{
		Tenant:   tenant,
		Plan:     "sample",
		Identity: "id-" + tenant,
		Range:    cursorSpan(10),
	})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	return h
}

func streamAndComplete(h Handle, revision uint64) {
	h.Grant(revision, 10)
	h.Read(10, cursor.Stats{Bytes: 10})
	h.Write(10, 10)
	h.Finish(Complete, "")
}

func TestCompletionsFollowFinishOrderNotStartOrder(t *testing.T) {
	r := newTestRegistry(t, 8, 16)

	// Slow download starts first, short download starts second but finishes first.
	slow := beginFor(t, r, "alpha")
	short := beginFor(t, r, "alpha")
	streamAndComplete(short, 1)
	streamAndComplete(slow, 1)

	page, err := r.Completions(CompletionFilter{Tenant: "alpha", Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Entries) != 2 || page.Latest != 2 || page.Oldest != 1 {
		t.Fatalf("unexpected page: %+v", page)
	}
	if page.Entries[0].Order != 1 || page.Entries[0].Session.ID != short.ID() {
		t.Fatalf("first finish should be the short download: %+v", page.Entries[0])
	}
	if page.Entries[1].Order != 2 || page.Entries[1].Session.ID != slow.ID() {
		t.Fatalf("second finish should be the slow download: %+v", page.Entries[1])
	}
	if page.Entries[0].Session.CompletionOrder != 1 ||
		page.Entries[1].Session.CompletionOrder != 2 {
		t.Fatalf("session records must carry their completion order: %+v", page.Entries)
	}
	if page.Next != 2 {
		t.Fatalf("a nonempty page must return its last order as the resume cursor: next=%d", page.Next)
	}
}

func TestCompletionsAreResumableInSmallPages(t *testing.T) {
	r := newTestRegistry(t, 16, 16)
	handles := make([]Handle, 5)
	for i := range handles {
		handles[i] = beginFor(t, r, "alpha")
	}
	// Finish in reverse start order to prove ordering tracks finishes.
	for i := len(handles) - 1; i >= 0; i-- {
		streamAndComplete(handles[i], 1)
	}

	var cursor uint64
	var orders []uint64
	for {
		page, err := r.Completions(CompletionFilter{Tenant: "alpha", After: cursor, Limit: 2})
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Entries) == 0 {
			if page.Next != 0 || page.Latest != 5 {
				t.Fatalf("drained page should report latest only: %+v", page)
			}
			break
		}
		if len(page.Entries) > 2 {
			t.Fatalf("page exceeded its limit: %d", len(page.Entries))
		}
		for _, e := range page.Entries {
			orders = append(orders, e.Order)
		}
		if page.Next != page.Entries[len(page.Entries)-1].Order {
			t.Fatalf("next cursor must resume after the last entry: %+v", page)
		}
		// Retrying the same cursor returns byte-for-byte the same page.
		retry, err := r.Completions(CompletionFilter{Tenant: "alpha", After: cursor, Limit: 2})
		if err != nil {
			t.Fatal(err)
		}
		if !samePage(page, retry) {
			t.Fatalf("retry at cursor %d changed the page:\n%+v\n%+v", cursor, page, retry)
		}
		cursor = page.Next
	}
	want := []uint64{1, 2, 3, 4, 5}
	if len(orders) != len(want) {
		t.Fatalf("collected %v, want %v", orders, want)
	}
	for i := range want {
		if orders[i] != want[i] {
			t.Fatalf("collected %v, want finish order %v", orders, want)
		}
	}
}

func TestCompletionsReportGapWhenHistoryIsOverwritten(t *testing.T) {
	r := newTestRegistry(t, 16, 3)
	var finished []Handle
	for i := 0; i < 6; i++ {
		h := beginFor(t, r, "alpha")
		streamAndComplete(h, 1)
		finished = append(finished, h)
	}
	if r.latest.HistoryDrops != 3 {
		t.Fatalf("expected three overwritten records, got %d", r.latest.HistoryDrops)
	}

	// A reader that last saw order 1 has lost positions 2 and 3.
	page, err := r.Completions(CompletionFilter{Tenant: "alpha", After: 1, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if page.Gap == nil || page.Gap.From != 2 || page.Gap.To != 3 {
		t.Fatalf("gap must name the lost inclusive range: %+v", page.Gap)
	}
	if page.Oldest != 4 || page.Latest != 6 {
		t.Fatalf("window bounds wrong: oldest=%d latest=%d", page.Oldest, page.Latest)
	}
	if len(page.Entries) != 3 {
		t.Fatalf("retained window holds three records: %+v", page.Entries)
	}
	for _, e := range page.Entries {
		if e.Order < 4 {
			t.Fatalf("overwritten record leaked back: %+v", e)
		}
	}

	// Resuming at the advertised oldest order clears the gap.
	catchUp, err := r.Completions(CompletionFilter{Tenant: "alpha", After: page.Oldest - 1, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if catchUp.Gap != nil {
		t.Fatalf("cursor inside the window must not gap: %+v", catchUp.Gap)
	}

	// A fresh reader starts after the retained window already rolled, so no
	// positions it asked for are missing; nothing is flagged.
	fresh, err := r.Completions(CompletionFilter{Tenant: "alpha", Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if fresh.Gap != nil || fresh.HistoryDrops != 3 {
		t.Fatalf("fresh cursor should rely on history_drops, not gap: %+v", fresh)
	}

	// An unknown session id now answers missing rather than stale data.
	if _, err := r.Get("alpha", finished[0].ID()); !errors.Is(err, ErrMissing) {
		t.Fatalf("evicted session should be missing, got %v", err)
	}
}

func TestCompletionsEnforceTenantBoundariesAndState(t *testing.T) {
	r := newTestRegistry(t, 16, 16)
	a1 := beginFor(t, r, "alpha")
	b1 := beginFor(t, r, "bravo")
	rejected := beginFor(t, r, "alpha")
	streamAndComplete(a1, 1)
	streamAndComplete(b1, 1)
	b1h := b1
	rejected.Grant(1, 10)
	rejected.Finish(Rejected, "policy")

	alpha, err := r.Completions(CompletionFilter{Tenant: "alpha", Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if len(alpha.Entries) != 2 {
		t.Fatalf("alpha sees only its own two finishes: %+v", alpha.Entries)
	}
	for _, e := range alpha.Entries {
		if e.Session.Tenant != "alpha" {
			t.Fatalf("tenant record leaked: %+v", e)
		}
	}

	bravo, err := r.Completions(CompletionFilter{Tenant: "bravo", Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if len(bravo.Entries) != 1 || bravo.Entries[0].Session.ID != b1h.ID() {
		t.Fatalf("bravo sees exactly its own finish: %+v", bravo.Entries)
	}

	onlyComplete, err := r.Completions(CompletionFilter{Tenant: "alpha", State: Complete, Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if len(onlyComplete.Entries) != 1 || onlyComplete.Entries[0].Session.State != Complete {
		t.Fatalf("state filter should keep only the complete finish: %+v", onlyComplete.Entries)
	}

	if _, err := r.Completions(CompletionFilter{Tenant: "alpha", Limit: 0}); !errors.Is(err, ErrFilter) {
		t.Fatalf("limit 0 must be rejected: %v", err)
	}
	if _, err := r.Completions(CompletionFilter{Tenant: "alpha", Limit: 501}); !errors.Is(err, ErrFilter) {
		t.Fatalf("limit over 500 must be rejected: %v", err)
	}
}

func TestCompletionsEmptyWindowAndFutureCursor(t *testing.T) {
	r := newTestRegistry(t, 4, 4)
	empty, err := r.Completions(CompletionFilter{Tenant: "alpha", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if empty.Latest != 0 || empty.Oldest != 0 || empty.Gap != nil || len(empty.Entries) != 0 {
		t.Fatalf("fresh registry should have an empty stream: %+v", empty)
	}

	h := beginFor(t, r, "alpha")
	streamAndComplete(h, 1)
	future, err := r.Completions(CompletionFilter{Tenant: "alpha", After: 99, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if future.Gap != nil || len(future.Entries) != 0 || future.Next != 0 || future.Latest != 1 {
		t.Fatalf("a future cursor waits, it is not a gap: %+v", future)
	}
}

func TestSessionsListAndGetRemainAvailable(t *testing.T) {
	r := newTestRegistry(t, 8, 8)
	first := beginFor(t, r, "alpha")
	second := beginFor(t, r, "alpha")
	streamAndComplete(second, 1)
	streamAndComplete(first, 1)

	// The legacy list keeps start-sequence ordering.
	list, err := r.List(Filter{Tenant: "alpha", Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if len(list.Entries) != 2 || list.Entries[0].ID != first.ID() || list.Entries[1].ID != second.ID() {
		t.Fatalf("session list must stay ordered by start sequence: %+v", list.Entries)
	}
	got, err := r.Get("alpha", first.ID())
	if err != nil || got.State != Complete {
		t.Fatalf("session detail must remain readable: %+v %v", got, err)
	}
	if _, err := r.Get("bravo", first.ID()); !errors.Is(err, ErrMissing) {
		t.Fatalf("other tenants cannot read the receipt: %v", err)
	}
}

func samePage(a, b Completions) bool {
	if len(a.Entries) != len(b.Entries) || a.Next != b.Next || a.Latest != b.Latest ||
		a.Oldest != b.Oldest || a.HistoryDrops != b.HistoryDrops {
		return false
	}
	for i := range a.Entries {
		if a.Entries[i].Order != b.Entries[i].Order ||
			a.Entries[i].Session.ID != b.Entries[i].Session.ID ||
			a.Entries[i].Session.State != b.Entries[i].Session.State {
			return false
		}
	}
	return fmt.Sprintf("%v", a.Gap) == fmt.Sprintf("%v", b.Gap)
}
