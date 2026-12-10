package cursor

import (
	"context"
	"net/http"
	"os"
	"testing"
	"time"

	"budgetcable/internal/plan"
)

func TestConditionOrder(t *testing.T) {
	entity := Entity{ETag: `"current"`, Modified: time.Unix(1600000000, 0), Length: 20}
	h := make(http.Header)
	h.Set("If-Match", `W/"current"`)
	h.Set("If-None-Match", `"current"`)
	if d := Decide(h, entity); d.Status != http.StatusPreconditionFailed {
		t.Fatalf("If-Match: %+v", d)
	}
	h.Del("If-Match")
	if d := Decide(h, entity); d.Status != http.StatusNotModified {
		t.Fatalf("If-None-Match: %+v", d)
	}
	h.Del("If-None-Match")
	h.Set("Range", "bytes=-3")
	h.Set("If-Range", `W/"current"`)
	if d := Decide(h, entity); d.Status != http.StatusOK || d.Span != (Span{0, 20}) {
		t.Fatalf("weak If-Range: %+v", d)
	}
	h.Set("If-Range", `"current"`)
	if d := Decide(h, entity); d.Status != http.StatusPartialContent || d.Span != (Span{17, 20}) {
		t.Fatalf("strong If-Range: %+v", d)
	}
}

func TestSameSecondReplacementDateValidators(t *testing.T) {
	// The store guarantees a replacement lands in a strictly later whole
	// second, so an old client holding only a date must be steered to the full
	// new entity while strong (ETag) validators stay precise.
	oldSecond := time.Unix(1600000000, 0).UTC()
	newSecond := oldSecond.Add(time.Second)
	oldEntity := Entity{ETag: `"old"`, Modified: oldSecond, Length: 10}
	newEntity := Entity{ETag: `"new"`, Modified: newSecond, Length: 12}
	oldDate := oldSecond.Format(http.TimeFormat)
	newDate := newSecond.Format(http.TimeFormat)

	// Range + stale If-Range date: full new entity, never a spliced tail.
	h := http.Header{}
	h.Set("Range", "bytes=5-")
	h.Set("If-Range", oldDate)
	if d := Decide(h, newEntity); d.Status != http.StatusOK || d.Partial || d.Span != (Span{0, 12}) {
		t.Fatalf("stale If-Range resume: %+v", d)
	}
	// If-Range carrying the current ETag still enables an exact resume.
	h.Set("If-Range", `"new"`)
	if d := Decide(h, newEntity); d.Status != http.StatusPartialContent || d.Span != (Span{5, 12}) {
		t.Fatalf("strong If-Range resume: %+v", d)
	}

	// Stale cache revalidation by date must not return 304.
	h = http.Header{}
	h.Set("If-Modified-Since", oldDate)
	if d := Decide(h, newEntity); d.Status != http.StatusOK {
		t.Fatalf("stale If-Modified-Since: %+v", d)
	}
	// A current-date revalidation still yields 304 for an unchanged entity.
	h.Set("If-Modified-Since", newDate)
	if d := Decide(h, newEntity); d.Status != http.StatusNotModified {
		t.Fatalf("current If-Modified-Since: %+v", d)
	}

	// If-Unmodified-Since must reject a client that still expects the old bytes.
	h = http.Header{}
	h.Set("If-Unmodified-Since", oldDate)
	if d := Decide(h, newEntity); d.Status != http.StatusPreconditionFailed {
		t.Fatalf("stale If-Unmodified-Since: %+v", d)
	}
	// Strong validators against the current export remain exact.
	h = http.Header{}
	h.Set("If-None-Match", `"new"`)
	if d := Decide(h, newEntity); d.Status != http.StatusNotModified {
		t.Fatalf("current If-None-Match: %+v", d)
	}
	h = http.Header{}
	h.Set("If-Match", `"old"`)
	if d := Decide(h, newEntity); d.Status != http.StatusPreconditionFailed {
		t.Fatalf("stale If-Match: %+v", d)
	}
	// And the previous generation, still served elsewhere, validates itself.
	h = http.Header{}
	h.Set("If-None-Match", `"old"`)
	if d := Decide(h, oldEntity); d.Status != http.StatusNotModified {
		t.Fatalf("old entity self-validation: %+v", d)
	}
}

func TestReaderAcrossDiscontiguousExtents(t *testing.T) {
	dir := t.TempDir()
	f, err := os.CreateTemp(dir, "data-")
	if err != nil {
		t.Fatal(err)
	}
	name := f.Name()
	if _, err := f.WriteString("0123456789"); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	m := plan.Manifest{
		Tenant: "a", Identity: "one", Size: 8,
		Segments: []plan.Segment{{Object: "same", Offset: 5, Length: 4}, {Object: "same", Offset: 1, Length: 4}},
	}
	view, err := BuildView(m, Span{2, 7})
	if err != nil {
		t.Fatal(err)
	}
	r, err := Open(view, func(_, _ string) (ReadCloserAt, int64, error) {
		f, err := os.Open(name)
		return f, 10, err
	})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	buf := make([]byte, 16)
	n, err := r.Read(context.Background(), buf)
	if err != nil || string(buf[:n]) != "78123" || r.Stats().ObjectOpens != 1 || r.Remaining() != 0 {
		t.Fatalf("read %q %+v %v", buf[:n], r.Stats(), err)
	}
}
