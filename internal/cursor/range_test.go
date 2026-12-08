package cursor

import (
	"context"
	"io"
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

func TestReaderRewindReReadsIdenticalBytes(t *testing.T) {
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
	view, err := BuildView(m, Span{2, 7}) // export bytes "78123"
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

	first := make([]byte, 2)
	if _, err := r.Read(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	if string(first) != "78" {
		t.Fatalf("first read = %q, want 78", first)
	}
	// Simulate a window reclaiming the staged span: rewind to the start and
	// re-read the whole export.
	if _, err := r.Seek(2, io.SeekStart); err != nil {
		t.Fatalf("seek: %v", err)
	}
	if r.Position() != 2 {
		t.Fatalf("position after seek = %d, want 2", r.Position())
	}
	rest := make([]byte, 5)
	if _, err := r.Read(context.Background(), rest); err != nil {
		t.Fatalf("re-read: %v", err)
	}
	if string(rest) != "78123" {
		t.Fatalf("re-read = %q, want 78123", rest)
	}
	if r.Remaining() != 0 {
		t.Fatalf("remaining = %d, want 0", r.Remaining())
	}

	// Seeks outside the span are rejected.
	if _, err := r.Seek(7, io.SeekStart); err == nil {
		t.Fatal("seek beyond span should fail")
	}
	if _, err := r.Seek(2, io.SeekCurrent); err == nil {
		t.Fatal("relative seeks should be rejected")
	}
}
