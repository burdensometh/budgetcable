package plan

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func rsTestStore(t *testing.T) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	s, err := Open(dir, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	return s, dir
}

func rsDeterministic(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(int(seed) + i*31 + (i>>3)*7)
	}
	return b
}

func rsDigest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func rsAppendChunk(t *testing.T, s *Store, tenant, d string, data []byte, start, total int64) UploadStatus {
	t.Helper()
	st, err := s.AppendUpload(context.Background(), tenant, d, AppendOptions{
		Start: start, ChunkLen: int64(len(data)), Total: total,
	}, bytes.NewReader(data))
	if err != nil {
		t.Fatalf("append at %d: %v", start, err)
	}
	return st
}

func TestResumableChunkedUploadAcrossRestart(t *testing.T) {
	ctx := context.Background()
	s, root := rsTestStore(t)
	content := rsDeterministic(300_000, 11)
	d := rsDigest(content)
	const tenant = "alpha"

	st, created, err := s.BeginUpload(ctx, tenant, d, int64(len(content)))
	if err != nil || !created || st.Received != 0 || st.Size != int64(len(content)) {
		t.Fatalf("begin: %+v created=%v err=%v", st, created, err)
	}

	first := content[:100_000]
	st = rsAppendChunk(t, s, tenant, d, first, 0, int64(len(content)))
	if st.Received != 100_000 || st.Complete {
		t.Fatalf("after first chunk: %+v", st)
	}
	st = rsAppendChunk(t, s, tenant, d, content[100_000:200_000], 100_000, int64(len(content)))
	if st.Received != 200_000 || st.Complete {
		t.Fatalf("after second chunk: %+v", st)
	}

	// Simulate a torn chunk tail left by a connection that died mid-write:
	// bytes beyond the committed offset must be trimmed on recovery.
	part := s.uploadPartPath(tenant, d)
	f, err := os.OpenFile(part, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(make([]byte, 500), 200_000); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := s.UploadStatus(ctx, tenant, d)
	if err != nil || before.Received != 200_000 {
		t.Fatalf("recovery status: %+v err=%v", before, err)
	}
	if fi, err := os.Stat(part); err != nil || fi.Size() != 200_000 {
		t.Fatalf("torn tail not trimmed: stat=%+v err=%v", fi, err)
	}

	// Restart the process: a brand-new Store over the same data directory must
	// still know the committed resume point.
	reopened, err := Open(root, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	afterRestart, err := reopened.UploadStatus(ctx, tenant, d)
	if err != nil || afterRestart.Received != 200_000 || afterRestart.Complete {
		t.Fatalf("after restart: %+v err=%v", afterRestart, err)
	}

	// Resume from the reported offset with the remaining bytes.
	final := rsAppendChunk(t, reopened, tenant, d, content[200_000:], 200_000, int64(len(content)))
	if !final.Complete || !final.Created || final.Received != int64(len(content)) || final.Object == nil {
		t.Fatalf("final chunk: %+v", final)
	}

	got, size, err := reopened.OpenObject(tenant, d)
	if err != nil {
		t.Fatalf("published object: %v", err)
	}
	defer got.Close()
	assembled, err := io.ReadAll(got)
	if err != nil || !bytes.Equal(assembled, content) || size != int64(len(content)) {
		t.Fatalf("assembled content mismatch: len=%d size=%d err=%v", len(assembled), size, err)
	}

	// The upload namespace is drained and exactly one object file exists.
	entries, err := os.ReadDir(s.uploadDirectory(tenant))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("staging files remain: %v", rsNames(entries))
	}
	objects, err := os.ReadDir(s.objectDir(tenant))
	if err != nil {
		t.Fatal(err)
	}
	if len(objects) != 1 || objects[0].Name() != d {
		t.Fatalf("object directory contents: %v", rsNames(objects))
	}

	// A status query after publication reports the existing object, not a new one.
	done, err := reopened.UploadStatus(ctx, tenant, d)
	if err != nil || !done.Complete || done.Created {
		t.Fatalf("post-complete status: %+v err=%v", done, err)
	}
}

func TestResumeWrongOffsetAndTotalDoNotTouchProgress(t *testing.T) {
	ctx := context.Background()
	s, _ := rsTestStore(t)
	const tenant = "alpha"
	content := rsDeterministic(50_000, 23)
	d := rsDigest(content)
	total := int64(len(content))

	rsAppendChunk(t, s, tenant, d, content[:20_000], 0, total)

	// Wrong offset: must be rejected and report the true retained position.
	bad, err := s.AppendUpload(ctx, tenant, d, AppendOptions{
		Start: 12_345, ChunkLen: 1000, Total: total,
	}, bytes.NewReader(content[12_345:13_345]))
	if !errors.Is(err, ErrOffsetMismatch) {
		t.Fatalf("expected ErrOffsetMismatch, got %v (status=%+v)", err, bad)
	}
	if bad.Received != 20_000 || bad.Size != total {
		t.Fatalf("error status must carry retained offset: %+v", bad)
	}
	if fi, err := os.Stat(s.uploadPartPath(tenant, d)); err != nil || fi.Size() != 20_000 {
		t.Fatalf("part changed after wrong offset: %+v err=%v", fi, err)
	}
	st, err := s.loadUploadState(tenant, d)
	if err != nil || st.Received != 20_000 {
		t.Fatalf("state changed after wrong offset: %+v err=%v", st, err)
	}

	// Conflicting total is rejected too.
	_, err = s.AppendUpload(ctx, tenant, d, AppendOptions{
		Start: 20_000, ChunkLen: 100, Total: total + 1,
	}, bytes.NewReader(content[20_000:20_100]))
	if !errors.Is(err, ErrUploadTotal) {
		t.Fatalf("expected ErrUploadTotal, got %v", err)
	}

	// Malformed bounds.
	_, err = s.AppendUpload(ctx, tenant, d, AppendOptions{Start: 0, ChunkLen: 10, Total: 5},
		bytes.NewReader([]byte("0123456789")))
	if !errors.Is(err, ErrUploadRange) {
		t.Fatalf("expected ErrUploadRange, got %v", err)
	}

	// Correct resume still assembles the exact content, proving progress survived.
	rest := content[20_000:]
	final := rsAppendChunk(t, s, tenant, d, rest, 20_000, total)
	if !final.Complete || !final.Created {
		t.Fatalf("resume after rejected requests failed: %+v", final)
	}
	f, _, err := s.OpenObject(tenant, d)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	got, _ := io.ReadAll(f)
	if !bytes.Equal(got, content) {
		t.Fatal("final content differs from source after offset errors")
	}
}

func TestResumeWrongDigestKeepsProgressAndPublishesNothing(t *testing.T) {
	ctx := context.Background()
	s, _ := rsTestStore(t)
	const tenant = "alpha"
	content := rsDeterministic(40_000, 37)
	wrong := rsDigest([]byte("this is not the uploaded content"))
	correct := rsDigest(content)
	total := int64(len(content))

	// Upload all bytes under the wrong digest key; final verification fails.
	st, err := s.AppendUpload(ctx, tenant, wrong, AppendOptions{Start: 0, ChunkLen: total, Total: total},
		bytes.NewReader(content))
	if !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("expected ErrDigestMismatch, got %v status=%+v", err, st)
	}
	if st.Received != total || st.Complete {
		t.Fatalf("failed digest status should retain all bytes: %+v", st)
	}
	if _, err := s.StatObject(tenant, wrong); !errors.Is(err, ErrNotFound) {
		t.Fatalf("bad digest must not publish an object: %v", err)
	}
	if fi, err := os.Stat(s.uploadPartPath(tenant, wrong)); err != nil || fi.Size() != total {
		t.Fatalf("retained part missing after digest failure: %+v err=%v", fi, err)
	}

	// A progress query still reports the retained prefix and stays incomplete.
	status, err := s.UploadStatus(ctx, tenant, wrong)
	if err != nil || status.Received != total || status.Complete {
		t.Fatalf("status after digest failure: %+v err=%v", status, err)
	}

	// The same bytes under the correct digest complete and publish one object.
	good := rsAppendChunk(t, s, tenant, correct, content, 0, total)
	if !good.Complete || !good.Created {
		t.Fatalf("correct-digest upload: %+v", good)
	}
	if _, err := s.StatObject(tenant, correct); err != nil {
		t.Fatalf("correct object not published: %v", err)
	}
	if _, err := s.StatObject(tenant, wrong); !errors.Is(err, ErrNotFound) {
		t.Fatalf("wrong-digest object appeared: %v", err)
	}

	// Aborting the bad upload removes only its staging.
	if err := s.AbortUpload(tenant, wrong); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(s.uploadStatePath(tenant, wrong)); !os.IsNotExist(err) {
		t.Fatalf("wrong upload state not aborted: %v", err)
	}
	if _, err := s.StatObject(tenant, correct); err != nil {
		t.Fatalf("abort touched the completed object: %v", err)
	}
}

func TestResumeRetryPublishesExactlyOneObject(t *testing.T) {
	ctx := context.Background()
	s, _ := rsTestStore(t)
	const tenant = "alpha"
	content := rsDeterministic(10_000, 51)
	d := rsDigest(content)
	total := int64(len(content))

	first := rsAppendChunk(t, s, tenant, d, content, 0, total)
	if !first.Created {
		t.Fatalf("first completion should create: %+v", first)
	}

	// Retry the final chunk (e.g. lost response): converges on the object.
	retry, err := s.AppendUpload(ctx, tenant, d, AppendOptions{Start: 0, ChunkLen: total, Total: total},
		bytes.NewReader(content))
	if err != nil || !retry.Complete || retry.Created {
		t.Fatalf("chunk retry: %+v err=%v", retry, err)
	}
	// Explicit finalize and begin are idempotent too.
	fin, err := s.CompleteUpload(ctx, tenant, d)
	if err != nil || !fin.Complete || fin.Created {
		t.Fatalf("complete retry: %+v err=%v", fin, err)
	}
	beg, created, err := s.BeginUpload(ctx, tenant, d, total)
	if err != nil || created || !beg.Complete {
		t.Fatalf("begin retry: %+v created=%v err=%v", beg, created, err)
	}
	// The legacy whole-file PUT remains idempotent on the same object.
	obj, err := s.PutObject(ctx, tenant, d, bytes.NewReader(content), total)
	if err != nil || obj.Created || obj.Size != total {
		t.Fatalf("legacy re-put: %+v err=%v", obj, err)
	}

	entries, err := os.ReadDir(s.objectDir(tenant))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != d {
		t.Fatalf("expected exactly one object %s, got %v", d, rsNames(entries))
	}
}

func TestResumeBeginRejectsOversize(t *testing.T) {
	s, _ := rsTestStore(t)
	if _, _, err := s.BeginUpload(context.Background(), "alpha", rsDigest([]byte("x")), s.maxUpload+1); !errors.Is(err, ErrSize) {
		t.Fatalf("oversize begin: %v", err)
	}
}

func TestCleanTemporaryPreservesResumableState(t *testing.T) {
	ctx := context.Background()
	s, root := rsTestStore(t)
	const tenant = "alpha"
	content := rsDeterministic(1234, 7)
	d := rsDigest(content)
	rsAppendChunk(t, s, tenant, d, content[:500], 0, int64(len(content)))

	// Orphaned legacy temp in objects and an orphaned state-write temp in uploads.
	if err := os.MkdirAll(s.objectDir(tenant), 0o700); err != nil {
		t.Fatal(err)
	}
	legacy := filepath.Join(s.objectDir(tenant), ".upload-stale.tmp")
	if err := os.WriteFile(legacy, []byte("stale"), 0o600); err != nil {
		t.Fatal(err)
	}
	stateTemp := filepath.Join(s.uploadDirectory(tenant), ".state-.tmp-123")
	if err := os.WriteFile(stateTemp, []byte("{bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	cleanup, err := s.CleanTemporary(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cleanup.Files != 2 || cleanup.Bytes != int64(len("stale")+len("{bad")) {
		t.Fatalf("cleanup=%+v", cleanup)
	}
	if _, err := os.Stat(s.uploadPartPath(tenant, d)); err != nil {
		t.Fatalf("resume part was removed by cleanup: %v", err)
	}
	if _, err := s.loadUploadState(tenant, d); err != nil {
		t.Fatalf("resume state was removed by cleanup: %v", err)
	}
	if _, err := os.Stat(legacy); !os.IsNotExist(err) {
		t.Fatalf("legacy temp survived: %v", err)
	}
	if _, err := os.Stat(stateTemp); !os.IsNotExist(err) {
		t.Fatalf("state temp survived: %v", err)
	}
	_ = root
}

func rsNames(entries []os.DirEntry) []string {
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}
