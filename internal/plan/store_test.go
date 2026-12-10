package plan

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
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

func digestOf(t *testing.T, content string) string {
	t.Helper()
	return fmt.Sprintf("%x", sha256.Sum256([]byte(content)))
}

func putContent(t *testing.T, s *Store, tenant, content string) string {
	t.Helper()
	d := digestOf(t, content)
	if _, err := s.PutObject(context.Background(), tenant, d, bytes.NewReader([]byte(content)), int64(len(content))); err != nil {
		t.Fatal(err)
	}
	return d
}

// Two distinct objects referenced in order; a third is shared by two segments
// so it counts once. Total unique bytes are 8 + 12 + 6.
func resumableFixture(t *testing.T) (*Store, Manifest) {
	t.Helper()
	s, err := Open(t.TempDir(), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	a := putContent(t, s, "a", "aaaaaaaa")
	b := putContent(t, s, "a", "bbbbbbbbbbbb")
	c := putContent(t, s, "a", "cccccc")
	draft := Draft{Name: "big", Segments: []Segment{
		{Object: a, Offset: 0, Length: 8},
		{Object: b, Offset: 0, Length: 6},
		{Object: c, Offset: 0, Length: 6},
		{Object: b, Offset: 6, Length: 6},
	}}
	m, _, err := s.Publish(context.Background(), "a", draft)
	if err != nil {
		t.Fatal(err)
	}
	return s, m
}

func TestImplicitProgressWalksForward(t *testing.T) {
	ctx := context.Background()
	s, m := resumableFixture(t)
	opts := VerifyOptions{Digest: true, ByteBudget: 6, ObjectLimit: 128}

	first, err := s.Verify(ctx, "a", "big", m.ETag(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if first.Resumed || first.Progress != ImplicitProgress || first.Complete {
		t.Fatalf("first pass: %+v", first)
	}
	if first.CheckedBytes != 0 || first.Results[0].ReadBytes != 6 || first.Results[0].State != Unchecked {
		t.Fatalf("first pass should stop mid-object after 6 bytes: %+v", first.Results[0])
	}

	second, err := s.Verify(ctx, "a", "big", m.ETag(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if !second.Resumed || second.Attempt != 2 {
		t.Fatalf("second pass should resume attempt 2: resumed=%v attempt=%d", second.Resumed, second.Attempt)
	}
	// The first object finishes; the second consumes the remaining 4 bytes of
	// the budget without being re-read from byte zero (no double counting).
	if second.Results[0].State != Healthy || second.CheckedBytes != 8 {
		t.Fatalf("second pass: %+v", second.Results)
	}
	// The leftover budget flows to the next object, which advances only as far
	// as the budget allows, and is not hashed from byte zero.
	if second.Results[1].ReadBytes != 4 || second.Results[1].State != Unchecked {
		t.Fatalf("budget should stop partway into object two: %+v", second.Results[1])
	}

	var pass Verification
	for i := 0; i < 8; i++ {
		pass, err = s.Verify(ctx, "a", "big", m.ETag(), opts)
		if err != nil {
			t.Fatal(err)
		}
		if pass.Complete {
			break
		}
	}
	if !pass.Complete || !pass.Healthy || pass.UniqueObjects != 3 {
		t.Fatalf("walk did not finish: %+v", pass)
	}
	if pass.CheckedBytes != 8+12+6 {
		t.Fatalf("each unique source should be hashed once: %d", pass.CheckedBytes)
	}
	if pass.Attempt != pass.Attempt || !pass.Resumed {
		t.Fatalf("final attempt metadata: %+v", pass)
	}
}

func TestResumeNeverReReadsCheckedBytes(t *testing.T) {
	ctx := context.Background()
	s, m := resumableFixture(t)
	var last Verification
	for i := 0; i < 40 && !last.Complete; i++ {
		var err error
		last, err = s.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{Digest: true, ByteBudget: 5, ObjectLimit: 2})
		if err != nil {
			t.Fatal(err)
		}
	}
	if !last.Healthy || !last.Complete {
		t.Fatalf("did not complete: %+v", last)
	}
	if last.CheckedBytes != 8+12+6 {
		t.Fatalf("total hashed bytes %d != unique bytes", last.CheckedBytes)
	}
	// Small budgets must still make monotonic progress rather than stall.
	if last.Attempt < 4 || last.Attempt > 40 {
		t.Fatalf("unexpected attempts %d", last.Attempt)
	}
}

func TestExplicitProgressRejectsReplannedVersion(t *testing.T) {
	ctx := context.Background()
	s, m := resumableFixture(t)
	first, err := s.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{Digest: true, ByteBudget: 4, ObjectLimit: 1, Progress: "audit"})
	if err != nil || first.Complete {
		t.Fatalf("first: %+v %v", first, err)
	}
	// Retry the same named progress on the same version continues it.
	again, err := s.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{Digest: true, ByteBudget: 8, ObjectLimit: 128, Progress: "audit"})
	if err != nil || !again.Resumed {
		t.Fatalf("retry: %+v %v", again, err)
	}
	// Replanning the name under a new range set changes its identity: the old
	// manifest is deleted, then a different draft takes the name.
	if err := s.Delete("a", "big", m.ETag()); err != nil {
		t.Fatal(err)
	}
	other := putContent(t, s, "a", "zzzzzzzzzzzzzzzzzz")
	if _, _, err := s.Publish(ctx, "a", Draft{Name: "big", Segments: []Segment{{Object: other, Offset: 0, Length: 3}}}); err != nil {
		t.Fatal(err)
	}
	replanned, err := s.Get("a", "big")
	if err != nil {
		t.Fatal(err)
	}
	if replanned.ETag() == m.ETag() {
		t.Fatal("expected a new plan version")
	}
	if _, err := s.Verify(ctx, "a", "big", replanned.ETag(), VerifyOptions{Digest: true, ByteBudget: 8, ObjectLimit: 128, Progress: "audit"}); !errors.Is(err, ErrProgressConflict) {
		t.Fatalf("resume across versions accepted: %v", err)
	}
	// The implicit run quietly restarts for the new version instead.
	fresh, err := s.Verify(ctx, "a", "big", replanned.ETag(), VerifyOptions{Digest: true, ByteBudget: 64, ObjectLimit: 128})
	if err != nil || fresh.Resumed || !fresh.Complete || !fresh.Healthy {
		t.Fatalf("implicit restart: %+v %v", fresh, err)
	}
}

func TestMissingObjectIsLocatedAndKeepsProgress(t *testing.T) {
	ctx := context.Background()
	s, m := resumableFixture(t)
	objs := collectRequirements(m)
	first, err := s.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{Digest: true, ByteBudget: 8, ObjectLimit: 1})
	if err != nil || first.Results[0].State != Healthy {
		t.Fatalf("first object: %+v %v", first, err)
	}
	// Remove the second source out from under the plan.
	if err := os.Remove(s.objectPath("a", objs[1].Digest)); err != nil {
		t.Fatal(err)
	}
	second, err := s.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{Digest: true, ByteBudget: 64, ObjectLimit: 128})
	if err != nil {
		t.Fatal(err)
	}
	if second.Healthy || !second.Complete {
		t.Fatalf("missing source must fail the pass: %+v", second)
	}
	if len(second.Results) < 2 || second.Results[1].State != MissingObject || second.Results[1].Digest != objs[1].Digest {
		t.Fatalf("missing object not localized: %+v", second.Results)
	}
	// The first completed check survives: it is still reported as healthy and
	// still counted even though a later object failed.
	if second.Results[0].State != Healthy || second.CheckedObjects != 3 {
		t.Fatalf("completed work was discarded: %+v", second.Results)
	}
}

func TestWrongDigestKeepsHealthyPrefix(t *testing.T) {
	ctx := context.Background()
	s, m := resumableFixture(t)
	objs := collectRequirements(m)
	if err := os.WriteFile(s.objectPath("a", objs[1].Digest), []byte("XXXXXXXXXXXX"), 0600); err != nil {
		t.Fatal(err)
	}
	report, err := s.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{Digest: true, ByteBudget: 1 << 20, ObjectLimit: 128})
	if err != nil {
		t.Fatal(err)
	}
	if report.Healthy || !report.Complete {
		t.Fatalf("corruption: %+v", report)
	}
	if report.Results[0].State != Healthy {
		t.Fatalf("first object should remain healthy: %+v", report.Results[0])
	}
	if report.Results[1].State != WrongDigest || report.Results[1].Digest != objs[1].Digest {
		t.Fatalf("wrong digest not localized: %+v", report.Results[1])
	}
}

func TestConcurrentSameProgressIsSerialized(t *testing.T) {
	ctx := context.Background()
	s, m := resumableFixture(t)
	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 3; j++ {
				v, err := s.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{Digest: true, ByteBudget: 4, ObjectLimit: 128, Progress: "race"})
				if err != nil {
					errs <- err
					return
				}
				if v.Progress != "race" || v.CheckedBytes > 8+12+6 {
					errs <- fmt.Errorf("bad report %+v", v)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	var final Verification
	var err error
	for j := 0; j < 64; j++ {
		final, err = s.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{Digest: true, ByteBudget: 5, ObjectLimit: 128, Progress: "race"})
		if err != nil {
			t.Fatal(err)
		}
		if final.Complete {
			break
		}
	}
	if !final.Complete || !final.Healthy || final.CheckedBytes != 8+12+6 {
		t.Fatalf("final: %+v", final)
	}
}

func TestProgressModeMismatchIsRefused(t *testing.T) {
	ctx := context.Background()
	s, m := resumableFixture(t)
	if _, err := s.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{Digest: true, ByteBudget: 4, ObjectLimit: 128, Progress: "audit"}); err != nil {
		t.Fatal(err)
	}
	// Same token but metadata mode cannot adopt the digest-mode checkpoint.
	if _, err := s.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{ObjectLimit: 128, Progress: "audit"}); !errors.Is(err, ErrProgressConflict) {
		t.Fatalf("mode switch reused checkpoint: %v", err)
	}
	// The implicit run also refuses to blend modes but restarts quietly.
	if _, err := s.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{Digest: true, ByteBudget: 4, ObjectLimit: 128}); err != nil {
		t.Fatal(err)
	}
	restarted, err := s.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{ObjectLimit: 128})
	if err != nil || restarted.Resumed || !restarted.Complete || !restarted.Healthy {
		t.Fatalf("metadata restart: %+v %v", restarted, err)
	}
}

func TestDeleteProgressRestartsFresh(t *testing.T) {
	ctx := context.Background()
	s, m := resumableFixture(t)
	if _, err := s.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{Digest: true, ByteBudget: 4, ObjectLimit: 128, Progress: "audit"}); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteProgress("a", "big", "audit"); err != nil {
		t.Fatal(err)
	}
	v, err := s.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{Digest: true, ByteBudget: 4, ObjectLimit: 128, Progress: "audit"})
	if err != nil || v.Resumed || v.Attempt != 1 {
		t.Fatalf("after delete: %+v %v", v, err)
	}
}

func TestProgressSurvivesReopen(t *testing.T) {
	ctx := context.Background()
	s, m := resumableFixture(t)
	if _, err := s.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{Digest: true, ByteBudget: 4, ObjectLimit: 128, Progress: "audit"}); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(s.root, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	again, err := reopened.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{Digest: true, ByteBudget: 8, ObjectLimit: 128, Progress: "audit"})
	if err != nil {
		t.Fatal(err)
	}
	if !again.Resumed || again.Attempt != 2 {
		t.Fatalf("checkpoint did not survive reopen: %+v", again)
	}
	var last Verification
	for i := 0; i < 32; i++ {
		last, err = reopened.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{Digest: true, ByteBudget: 8, ObjectLimit: 128, Progress: "audit"})
		if err != nil {
			t.Fatal(err)
		}
		if last.Complete {
			break
		}
	}
	if !last.Complete || !last.Healthy || last.CheckedBytes != 8+12+6 {
		t.Fatalf("resumed run: %+v", last)
	}
}

func TestMetadataMissingObject(t *testing.T) {
	ctx := context.Background()
	s, m := resumableFixture(t)
	objs := collectRequirements(m)
	if err := os.Remove(s.objectPath("a", objs[2].Digest)); err != nil {
		t.Fatal(err)
	}
	report, err := s.Verify(ctx, "a", "big", m.ETag(), VerifyOptions{ObjectLimit: 128})
	if err != nil {
		t.Fatal(err)
	}
	if !report.Complete || report.Healthy {
		t.Fatalf("metadata pass: %+v", report)
	}
	if report.Results[2].State != MissingObject {
		t.Fatalf("missing object not located: %+v", report.Results[2])
	}
	// Both healthy entries earlier in the order are still intact.
	for i := 0; i < 2; i++ {
		if report.Results[i].State != Healthy {
			t.Fatalf("object %d lost: %+v", i, report.Results[i])
		}
	}
}
