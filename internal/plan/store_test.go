package plan

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func fixture(t *testing.T) (*Store, string) {
	t.Helper()
	r, err := Open(t.TempDir(), 256)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("0123456789")
	d := fmt.Sprintf("%x", sha256.Sum256(data))
	obj, err := r.PutObject(context.Background(), "a", d, bytes.NewReader(data), int64(len(data)))
	if err != nil || !obj.Created || obj.Size != 10 {
		t.Fatalf("put: %+v %v", obj, err)
	}
	return r, d
}

func TestPersistenceAndDigestVerification(t *testing.T) {
	ctx := context.Background()
	s, d := fixture(t)
	draft := Draft{Name: "example", Segments: []Segment{{Object: d, Offset: 2, Length: 3}, {Object: d, Offset: 0, Length: 2}}}
	m, added, err := s.Publish(ctx, "a", draft)
	if err != nil || !added || m.Size != 5 {
		t.Fatalf("publish: %+v %v", m, err)
	}
	reopened, err := Open(s.root, 256)
	if err != nil {
		t.Fatal(err)
	}
	got, err := reopened.Get("a", "example")
	if err != nil || got.ETag() != m.ETag() {
		t.Fatalf("reopen: %+v %v", got, err)
	}
	partial, err := s.Verify(ctx, "a", "example", m.ETag(), VerifyOptions{Digest: true, ObjectLimit: 5, ByteBudget: 9})
	if err != nil || partial.Complete || partial.CheckedBytes != 0 {
		t.Fatalf("partial: %+v %v", partial, err)
	}
	report, err := s.Verify(ctx, "a", "example", m.ETag(), VerifyOptions{Digest: true, ObjectLimit: 5, ByteBudget: 10})
	if err != nil || !report.Complete || !report.Healthy || report.UniqueObjects != 1 || report.CheckedBytes != 10 {
		t.Fatalf("verify: %+v %v", report, err)
	}
	if err := os.WriteFile(s.objectPath("a", d), []byte("9876543210"), 0600); err != nil {
		t.Fatal(err)
	}
	corrupt, err := s.Verify(ctx, "a", "example", m.ETag(), VerifyOptions{Digest: true, ObjectLimit: 5, ByteBudget: 10})
	if err != nil || !corrupt.Complete || corrupt.Healthy || corrupt.Results[0].State != WrongDigest {
		t.Fatalf("corrupt: %+v %v", corrupt, err)
	}
}

func TestRevisionGuardAndCleanup(t *testing.T) {
	ctx := context.Background()
	s, d := fixture(t)
	draft := Draft{Name: "copy", Segments: []Segment{{Object: d, Offset: 1, Length: 2}}}
	if _, _, err := s.Publish(ctx, "other", draft); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-tenant object was accepted: %v", err)
	}
	manifest, _, err := s.Publish(ctx, "a", draft)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Delete("a", "copy", `"other"`); !errors.Is(err, ErrConflict) {
		t.Fatalf("unexpected deletion outcome: %v", err)
	}
	tmp := filepath.Join(s.objectDir("a"), ".upload-old.tmp")
	if err := os.WriteFile(tmp, []byte("tail"), 0600); err != nil {
		t.Fatal(err)
	}
	cleanup, err := s.CleanTemporary(ctx)
	if err != nil || cleanup.Files != 1 || cleanup.Bytes != 4 {
		t.Fatalf("cleanup: %+v %v", cleanup, err)
	}
	if _, err := s.StatObject("a", d); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete("a", "copy", manifest.ETag()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get("a", "copy"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted plan still exists: %v", err)
	}
}
