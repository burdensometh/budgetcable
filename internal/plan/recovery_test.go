package plan

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func ex05RecoveryContent(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte((i*31 + 7) & 0xff)
	}
	return b
}

func ex05DigestOf(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// TestPutObjectRepairsSameLengthCorruption reproduces the incident: a stored
// object keeps its length but its bytes no longer match the digest label.
// A digest-verified re-upload with the same identity must replace the bad
// file atomically and make every later read return the original content.
func TestPutObjectRepairsSameLengthCorruption(t *testing.T) {
	ctx := context.Background()
	store, err := Open(t.TempDir(), 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	good := ex05RecoveryContent(1 << 20)
	digest := ex05DigestOf(good)

	first, err := store.PutObject(ctx, "alpha", digest, bytes.NewReader(good), int64(len(good)))
	if err != nil || !first.Created || first.Size != int64(len(good)) {
		t.Fatalf("initial put: %+v %v", first, err)
	}

	draft := Draft{Name: "main", Segments: []Segment{{Object: digest, Offset: 0, Length: int64(len(good))}}}
	manifest, added, err := store.Publish(ctx, "alpha", draft)
	if err != nil || !added {
		t.Fatalf("publish: %+v added=%v err=%v", manifest, added, err)
	}

	// Inspection finds the length-correct but corrupted source file.
	corrupt := make([]byte, len(good))
	for i := range corrupt {
		corrupt[i] = byte((i*17 + 3) & 0xff)
	}
	if bytes.Equal(corrupt, good) {
		t.Fatal("test corruption accidentally matches good content")
	}
	if err := os.WriteFile(store.objectPath("alpha", digest), corrupt, 0600); err != nil {
		t.Fatal(err)
	}
	report, err := store.Verify(ctx, "alpha", "main", manifest.ETag(),
		VerifyOptions{Digest: true, ObjectLimit: 8, ByteBudget: int64(len(good))})
	if err != nil {
		t.Fatal(err)
	}
	if report.Healthy || !report.Complete || report.Results[0].State != WrongDigest {
		t.Fatalf("expected wrong_digest, got %+v", report.Results)
	}

	// The documented recovery path: re-upload the original bytes under the
	// unchanged digest identity.
	recovered, err := store.PutObject(ctx, "alpha", digest, bytes.NewReader(good), int64(len(good)))
	if err != nil {
		t.Fatalf("recovery put failed: %v", err)
	}
	if recovered.Created {
		t.Fatal("recovery must keep the existing identity (Created=false -> 200)")
	}
	if recovered.Size != int64(len(good)) {
		t.Fatalf("recovery size = %d", recovered.Size)
	}

	// Recovery confirmed: verification is healthy again.
	report, err = store.Verify(ctx, "alpha", "main", manifest.ETag(),
		VerifyOptions{Digest: true, ObjectLimit: 8, ByteBudget: int64(len(good))})
	if err != nil {
		t.Fatal(err)
	}
	if !report.Complete || !report.Healthy || report.Results[0].State != Healthy {
		t.Fatalf("post-recovery verify: %+v", report.Results)
	}

	// Full read and a range read both return the original content.
	f, size, err := store.OpenObject("alpha", digest)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(f)
	f.Close()
	if err != nil || size != int64(len(good)) || !bytes.Equal(got, good) {
		t.Fatalf("full read after recovery: size=%d err=%v equal=%v", size, err, bytes.Equal(got, good))
	}
	rf, _, err := store.OpenObject("alpha", digest)
	if err != nil {
		t.Fatal(err)
	}
	rangeBuf := make([]byte, 4096)
	n, err := rf.ReadAt(rangeBuf, int64(len(good))/2)
	rf.Close()
	if err != nil || n != len(rangeBuf) || !bytes.Equal(rangeBuf, good[len(good)/2:len(good)/2+4096]) {
		t.Fatalf("range read after recovery: n=%d err=%v", n, err)
	}

	// No temporary upload files remain behind.
	entries, err := os.ReadDir(store.objectDir("alpha"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".tmp" || len(e.Name()) > 8 && e.Name()[:8] == ".upload-" {
			t.Fatalf("temporary file left behind: %s", e.Name())
		}
	}
}

// TestIdempotentReuploadKeepsFileInode ensures a genuinely matching re-upload
// is a no-op at the storage layer (no replacement, no generation bump).
func TestIdempotentReuploadKeepsFileInode(t *testing.T) {
	ctx := context.Background()
	store, err := Open(t.TempDir(), 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	content := []byte("idempotent-content-0123456789")
	digest := ex05DigestOf(content)
	if _, err := store.PutObject(ctx, "alpha", digest, bytes.NewReader(content), int64(len(content))); err != nil {
		t.Fatal(err)
	}
	before, err := inspectRegular(store.objectPath("alpha", digest))
	if err != nil {
		t.Fatal(err)
	}
	key := ex05GuardKey("alpha", digest)
	genBefore := store.Guard().Generation(key)
	if _, err := store.PutObject(ctx, "alpha", digest, bytes.NewReader(content), int64(len(content))); err != nil {
		t.Fatal(err)
	}
	after, err := inspectRegular(store.objectPath("alpha", digest))
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(before, after) {
		t.Fatal("matching re-upload must not replace the stored file")
	}
	if got := store.Guard().Generation(key); got != genBefore {
		t.Fatalf("idempotent re-upload bumped generation from %d to %d", genBefore, got)
	}
}

// TestRecoveryConcurrentWithReaders exercises the switch while readers and
// other tenants are active. Run under -race in CI.
func TestRecoveryConcurrentWithReaders(t *testing.T) {
	ctx := context.Background()
	store, err := Open(t.TempDir(), 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	good := ex05RecoveryContent(512 << 10)
	digest := ex05DigestOf(good)
	if _, err := store.PutObject(ctx, "alpha", digest, bytes.NewReader(good), int64(len(good))); err != nil {
		t.Fatal(err)
	}
	other := []byte("bravo-still-serves-0123456789abcdef")
	otherDigest := ex05DigestOf(other)
	if _, err := store.PutObject(ctx, "bravo", otherDigest, bytes.NewReader(other), int64(len(other))); err != nil {
		t.Fatal(err)
	}

	corrupt := ex05RecoveryContent(len(good) + 1)[:len(good)]
	for i := range corrupt {
		corrupt[i] ^= 0xff
	}
	if err := os.WriteFile(store.objectPath("alpha", digest), corrupt, 0600); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			buf := make([]byte, len(good))
			for i := 0; i < 60; i++ {
				f, size, openErr := store.OpenObject("alpha", digest)
				if openErr != nil {
					t.Errorf("reader %d open: %v", seed, openErr)
					return
				}
				n, readErr := io.ReadFull(f, buf)
				f.Close()
				if readErr != nil || int64(n) != size {
					t.Errorf("reader %d read: n=%d size=%d err=%v", seed, n, size, readErr)
					return
				}
			}
		}(r)
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 30; i++ {
				if _, err := store.PutObject(ctx, "bravo", otherDigest,
					bytes.NewReader(other), int64(len(other))); err != nil {
					t.Errorf("bravo re-upload: %v", err)
					return
				}
			}
		}()
	}

	// The recovery switch happens while the reader fleet is active.
	if _, err := store.PutObject(ctx, "alpha", digest, bytes.NewReader(good), int64(len(good))); err != nil {
		t.Fatalf("concurrent recovery: %v", err)
	}
	wg.Wait()

	f, _, err := store.OpenObject("alpha", digest)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(f)
	f.Close()
	if err != nil || !bytes.Equal(got, good) {
		t.Fatalf("post-recovery content mismatch: err=%v equal=%v", err, bytes.Equal(got, good))
	}
}

// ex05GuardKey keeps test imports local to the plan package without
// importing objectguard in every assertion.
func ex05GuardKey(tenant, digest string) string {
	return fmt.Sprintf("%s\x00%s", tenant, digest)
}
