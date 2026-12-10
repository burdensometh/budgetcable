package plan

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"testing"
	"time"
)

func putObjectBytes(t *testing.T, s *Store, tenant string, data []byte) string {
	t.Helper()
	d := fmt.Sprintf("%x", sha256.Sum256(data))
	if _, err := s.PutObject(context.Background(), tenant, d, bytes.NewReader(data), int64(len(data))); err != nil {
		t.Fatalf("put object: %v", err)
	}
	return d
}

func TestSameSecondReplacementGetsDistinguishableTimestamp(t *testing.T) {
	ctx := context.Background()
	s, firstDigest := fixture(t)
	secondDigest := putObjectBytes(t, s, "a", []byte("ABCDEFGHIJ"))

	base := time.Date(2026, 12, 10, 11, 22, 33, 424242, time.UTC)
	clock := base
	s.now = func() time.Time { return clock }

	draftOne := Draft{Name: "rev", Segments: []Segment{{Object: firstDigest, Offset: 0, Length: 4}}}
	first, added, err := s.Publish(ctx, "a", draftOne)
	if err != nil || !added {
		t.Fatalf("first publish: %+v %v", first, err)
	}

	// Delete and re-publish different content within the same whole second.
	clock = base.Add(120 * time.Millisecond)
	if err := s.Delete("a", "rev", first.ETag()); err != nil {
		t.Fatalf("delete: %v", err)
	}
	clock = base.Add(240 * time.Millisecond)
	draftTwo := Draft{Name: "rev", Segments: []Segment{{Object: secondDigest, Offset: 0, Length: 5}}}
	second, added, err := s.Publish(ctx, "a", draftTwo)
	if err != nil || !added {
		t.Fatalf("replacement publish: %+v %v", second, err)
	}
	if second.Identity == first.Identity {
		t.Fatal("replacement kept the old identity")
	}
	wantSecond := base.Truncate(time.Second).Add(time.Second)
	if !second.PublishedAt.Equal(wantSecond) {
		t.Fatalf("replacement published at %v, want %v", second.PublishedAt, wantSecond)
	}
	if !second.PublishedAt.Truncate(time.Second).After(first.PublishedAt.Truncate(time.Second)) {
		t.Fatalf("replacement second %v not after original second %v",
			second.PublishedAt.Truncate(time.Second), first.PublishedAt.Truncate(time.Second))
	}
	if _, err := os.Stat(s.tombstonePath("a", "rev")); !os.IsNotExist(err) {
		t.Fatalf("tombstone not reclaimed after re-publish: %v", err)
	}

	// The distinction must survive a process restart that reopens the store.
	reopened, err := Open(s.root, 256)
	if err != nil {
		t.Fatal(err)
	}
	got, err := reopened.Get("a", "rev")
	if err != nil || got.Identity != second.Identity || !got.PublishedAt.Equal(second.PublishedAt) {
		t.Fatalf("reopened manifest: %+v %v", got, err)
	}
}

func TestTombstoneSurvivesRestartAndForcesBumpLater(t *testing.T) {
	ctx := context.Background()
	s, firstDigest := fixture(t)
	secondDigest := putObjectBytes(t, s, "a", []byte("ABCDEFGHIJ"))

	base := time.Date(2026, 12, 10, 9, 8, 7, 100, time.UTC)
	clock := base
	s.now = func() time.Time { return clock }

	first, _, err := s.Publish(ctx, "a", Draft{Name: "rev", Segments: []Segment{{Object: firstDigest, Offset: 0, Length: 4}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Delete("a", "rev", first.ETag()); err != nil {
		t.Fatal(err)
	}

	// A fresh process reopens the directory after the original second has passed.
	reopened, err := Open(s.root, 256)
	if err != nil {
		t.Fatal(err)
	}
	later := base.Add(2 * time.Second)
	reopened.now = func() time.Time { return later }
	replacement, added, err := reopened.Publish(ctx, "a",
		Draft{Name: "rev", Segments: []Segment{{Object: secondDigest, Offset: 0, Length: 5}}})
	if err != nil || !added {
		t.Fatalf("post-restart publish: %+v %v", replacement, err)
	}
	if !replacement.PublishedAt.Equal(later) {
		t.Fatalf("later replacement moved to %v, want unchanged %v", replacement.PublishedAt, later)
	}

	// Reopen once more while still inside the removed version's second.
	if err := reopened.Delete("a", "rev", replacement.ETag()); err != nil {
		t.Fatal(err)
	}
	again, err := Open(s.root, 256)
	if err != nil {
		t.Fatal(err)
	}
	sameSecond := replacement.PublishedAt.Add(250 * time.Millisecond)
	again.now = func() time.Time { return sameSecond }
	third, _, err := again.Publish(ctx, "a",
		Draft{Name: "rev", Segments: []Segment{{Object: firstDigest, Offset: 1, Length: 3}}})
	if err != nil {
		t.Fatal(err)
	}
	if !third.PublishedAt.Equal(replacement.PublishedAt.Truncate(time.Second).Add(time.Second)) {
		t.Fatalf("same-second post-restart replacement at %v", third.PublishedAt)
	}
}

func TestIdenticalReplacementAfterDeleteKeepsTimestamp(t *testing.T) {
	ctx := context.Background()
	s, digest := fixture(t)
	base := time.Date(2026, 12, 10, 5, 4, 3, 999, time.UTC)
	clock := base
	s.now = func() time.Time { return clock }

	draft := Draft{Name: "rev", Segments: []Segment{{Object: digest, Offset: 0, Length: 4}}}
	first, _, err := s.Publish(ctx, "a", draft)
	if err != nil {
		t.Fatal(err)
	}
	clock = base.Add(200 * time.Millisecond)
	if err := s.Delete("a", "rev", first.ETag()); err != nil {
		t.Fatal(err)
	}
	clock = base.Add(400 * time.Millisecond)
	again, added, err := s.Publish(ctx, "a", draft)
	if err != nil || !added {
		t.Fatalf("identical re-publish: %+v %v", again, err)
	}
	// Same identity (and ETag); the sub-second stamp may differ but the
	// second-resolution HTTP date must stay identical so caches stay coherent.
	if again.Identity != first.Identity ||
		!again.PublishedAt.Truncate(time.Second).Equal(first.PublishedAt.Truncate(time.Second)) {
		t.Fatalf("identical content changed its HTTP-date second: first %v again %v",
			first.PublishedAt, again.PublishedAt)
	}
}

func TestNaturalClockReplacementInLaterSecondUnchanged(t *testing.T) {
	ctx := context.Background()
	s, firstDigest := fixture(t)
	secondDigest := putObjectBytes(t, s, "a", []byte("ABCDEFGHIJ"))
	first, _, err := s.Publish(ctx, "a", Draft{Name: "rev", Segments: []Segment{{Object: firstDigest, Offset: 0, Length: 4}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Delete("a", "rev", first.ETag()); err != nil {
		t.Fatal(err)
	}
	before := s.now()
	second, added, err := s.Publish(ctx, "a", Draft{Name: "rev", Segments: []Segment{{Object: secondDigest, Offset: 0, Length: 5}}})
	if err != nil || !added {
		t.Fatalf("replacement: %+v %v", second, err)
	}
	if second.PublishedAt.Before(before) {
		t.Fatalf("replacement timestamp %v predates the publish call %v", second.PublishedAt, before)
	}
}

func TestInventoryCountsTombstoneAsKnownFile(t *testing.T) {
	ctx := context.Background()
	s, digest := fixture(t)
	m, _, err := s.Publish(ctx, "a", Draft{Name: "gone", Segments: []Segment{{Object: digest, Offset: 0, Length: 2}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Delete("a", "gone", m.ETag()); err != nil {
		t.Fatal(err)
	}
	report, err := s.Inventory(ctx, []string{"a"}, 100)
	if err != nil {
		t.Fatal(err)
	}
	row := report.Tenants[0]
	if row.TombstoneFiles != 1 || row.TombstoneBytes <= 0 || row.PlanFiles != 0 || row.Unrecognized != 0 {
		t.Fatalf("tombstone inventory row: %+v", row)
	}
}
