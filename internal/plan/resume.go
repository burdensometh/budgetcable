package plan

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Resumable uploads are staged below <root>/<tenant>/uploads/.
//
// An upload is identified by its tenant and the SHA-256 digest of the complete
// content. The committed byte prefix lives in "<digest>.part";
// "<digest>.state.json" is the durable commit record whose Received offset is
// the only position a client may append at. The state file is replaced
// atomically after every fully received chunk, so a broken connection or a
// process restart can never make the reported resume point move backwards or
// include a half-written chunk: an uncommitted tail in the part file is
// truncated during recovery.
//
// The final object name objects/<digest> is created only after the assembled
// bytes hash to the declared digest and the part is renamed into place. Until
// that rename the digest does not exist as an object, so plans cannot reference
// it and exports cannot contain it.

const (
	uploadVersion         = 1
	uploadDirName         = "uploads"
	uploadPartSuffix      = ".part"
	uploadStateSuffix     = ".state.json"
	uploadStateTempPrefix = ".state-.tmp-"
	uploadStateMaxSize    = 4 << 10
)

var (
	// ErrOffsetMismatch means a chunk did not start at the committed offset.
	// The committed prefix is left untouched.
	ErrOffsetMismatch = errors.New("upload offset does not match the retained prefix")
	// ErrDigestMismatch means the assembled content hash is not the upload key.
	ErrDigestMismatch = errors.New("assembled upload digest does not match the declared digest")
	// ErrUploadRange means a chunk range or declared length is malformed.
	ErrUploadRange = errors.New("invalid upload byte range")
	// ErrUploadTotal means the declared total length disagrees with the session.
	ErrUploadTotal = errors.New("declared upload length conflicts with the retained upload")
	// ErrUploadIncomplete means a finalize was requested before every byte arrived.
	ErrUploadIncomplete = errors.New("upload has not received its complete length")
	// ErrUploadUnknown means no state record and no published object exist for
	// the digest key; clients treat it as a resume offset of zero.
	ErrUploadUnknown = errors.New("no retained resumable upload")
)

// UploadState is the durable commit record for one digest-keyed upload.
type UploadState struct {
	Version  int       `json:"version"`
	Tenant   string    `json:"tenant"`
	Digest   string    `json:"digest"`
	Total    int64     `json:"total"`
	Received int64     `json:"received"`
	Created  time.Time `json:"created"`
	Updated  time.Time `json:"updated"`
}

// UploadStatus is the public resume point reported to clients. Every offset
// field carries the same committed position so different client conventions
// can read the name they expect.
type UploadStatus struct {
	Tenant        string  `json:"tenant"`
	Digest        string  `json:"digest"`
	Size          int64   `json:"size"`
	Received      int64   `json:"received"`
	Offset        int64   `json:"offset"`
	BytesReceived int64   `json:"bytes_received"`
	Uploaded      int64   `json:"uploaded"`
	Complete      bool    `json:"complete"`
	Created       bool    `json:"created,omitempty"`
	Object        *Object `json:"object,omitempty"`
}

// AppendOptions describes one chunk write. Start is the zero-based offset of
// the first body byte. ChunkLen is the exact number of body bytes; zero means
// the body runs until EOF (used by chunked request bodies). Total, when
// positive, declares the complete object length.
type AppendOptions struct {
	Start    int64
	ChunkLen int64
	Total    int64
}

func (s *Store) uploadDirectory(tenant string) string {
	return filepath.Join(s.root, tenant, uploadDirName)
}

func (s *Store) uploadPartPath(tenant, digest string) string {
	return filepath.Join(s.uploadDirectory(tenant), digest+uploadPartSuffix)
}

func (s *Store) uploadStatePath(tenant, digest string) string {
	return filepath.Join(s.uploadDirectory(tenant), digest+uploadStateSuffix)
}

// uploadLock serializes chunks for one digest key. The exclusive store lock is
// held by the process flock at startup, so cross-process coordination is the
// directory lock; this map only serializes goroutines inside one process.
func (s *Store) uploadLock(tenant, digest string) *sync.Mutex {
	key := tenant + "/" + digest
	s.uploadLocksMu.Lock()
	defer s.uploadLocksMu.Unlock()
	if s.uploadLocks == nil {
		s.uploadLocks = make(map[string]*sync.Mutex)
	}
	mu, ok := s.uploadLocks[key]
	if !ok {
		mu = &sync.Mutex{}
		s.uploadLocks[key] = mu
	}
	return mu
}

func statusFromState(st UploadState) UploadStatus {
	return UploadStatus{
		Tenant:        st.Tenant,
		Digest:        st.Digest,
		Size:          st.Total,
		Received:      st.Received,
		Offset:        st.Received,
		BytesReceived: st.Received,
		Uploaded:      st.Received,
	}
}

func completeStatus(tenant, digest string, size int64, created bool) UploadStatus {
	return UploadStatus{
		Tenant:        tenant,
		Digest:        digest,
		Size:          size,
		Received:      size,
		Offset:        size,
		BytesReceived: size,
		Uploaded:      size,
		Complete:      true,
		Created:       created,
		Object:        &Object{Digest: digest, Size: size, Created: created},
	}
}

func (s *Store) loadUploadState(tenant, digest string) (UploadState, error) {
	path := s.uploadStatePath(tenant, digest)
	fi, err := inspectRegular(path)
	if err != nil {
		return UploadState{}, err
	}
	if fi.Size() > uploadStateMaxSize {
		return UploadState{}, fmt.Errorf("%w: upload state too large", ErrCorrupt)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return UploadState{}, err
	}
	var st UploadState
	if err := json.Unmarshal(raw, &st); err != nil {
		return UploadState{}, fmt.Errorf("%w: upload state: %v", ErrCorrupt, err)
	}
	if st.Version != uploadVersion || st.Tenant != tenant || st.Digest != digest ||
		st.Total < 0 || st.Received < 0 || st.Received > st.Total ||
		st.Created.IsZero() || st.Updated.IsZero() {
		return UploadState{}, fmt.Errorf("%w: upload state header", ErrCorrupt)
	}
	if st.Total > s.maxUpload {
		return UploadState{}, fmt.Errorf("%w: upload state exceeds limit", ErrSize)
	}
	return st, nil
}

// saveUploadState persists the commit record via temp file + atomic rename and
// fsyncs the directory so the offset survives a crash or restart.
func (s *Store) saveUploadState(st UploadState) error {
	dir := s.uploadDirectory(st.Tenant)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, uploadStateTempPrefix+"*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	defer f.Close()
	enc := json.NewEncoder(f)
	if err := enc.Encode(st); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(name, s.uploadStatePath(st.Tenant, st.Digest)); err != nil {
		return err
	}
	return syncDir(dir)
}

// recoverUploadTail discards bytes in the part file beyond the committed
// offset. Such a tail is exactly a chunk whose write was interrupted before
// the state commit. A part shorter than the committed offset is corruption.
func (s *Store) recoverUploadTail(st *UploadState) error {
	part := s.uploadPartPath(st.Tenant, st.Digest)
	fi, err := os.Lstat(part)
	if errors.Is(err, ErrNotFound) || os.IsNotExist(err) {
		if st.Received != 0 {
			return fmt.Errorf("%w: retained part is missing", ErrCorrupt)
		}
		return nil
	}
	if err != nil {
		return err
	}
	if !fi.Mode().IsRegular() {
		return fmt.Errorf("%w: upload part is not a regular file", ErrCorrupt)
	}
	size := fi.Size()
	if size < st.Received {
		return fmt.Errorf("%w: upload part shorter than committed offset", ErrCorrupt)
	}
	if size == st.Received {
		return nil
	}
	f, err := os.OpenFile(part, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	if err := f.Truncate(st.Received); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return syncDir(s.uploadDirectory(st.Tenant))
}

// BeginUpload creates (or returns) the durable record for a digest-keyed
// upload. It is idempotent: repeating the same declaration returns the
// retained progress; a conflicting total is rejected.
func (s *Store) BeginUpload(ctx context.Context, tenant, digest string, total int64) (UploadStatus, bool, error) {
	if !ValidName(tenant) || !ValidDigest(digest) {
		return UploadStatus{}, false, ErrInvalid
	}
	if total < 0 || total > s.maxUpload {
		return UploadStatus{}, false, ErrSize
	}
	if err := ctx.Err(); err != nil {
		return UploadStatus{}, false, err
	}
	mu := s.uploadLock(tenant, digest)
	mu.Lock()
	defer mu.Unlock()

	if fi, err := inspectRegular(s.objectPath(tenant, digest)); err == nil {
		return completeStatus(tenant, digest, fi.Size(), false), false, nil
	} else if !errors.Is(err, ErrNotFound) {
		return UploadStatus{}, false, err
	}
	if st, err := s.loadUploadState(tenant, digest); err == nil {
		if total != 0 && st.Total != 0 && total != st.Total {
			return statusFromState(st), false, ErrUploadTotal
		}
		if st.Total == 0 && total != 0 {
			st.Total = total
			st.Updated = s.now().UTC()
			if err := s.saveUploadState(st); err != nil {
				return UploadStatus{}, false, err
			}
		}
		return statusFromState(st), false, nil
	} else if !errors.Is(err, ErrNotFound) {
		return UploadStatus{}, false, err
	}

	if _, err := ensureDirectory(s.root, tenant, uploadDirName); err != nil {
		return UploadStatus{}, false, err
	}
	now := s.now().UTC()
	st := UploadState{
		Version:  uploadVersion,
		Tenant:   tenant,
		Digest:   digest,
		Total:    total,
		Received: 0,
		Created:  now,
		Updated:  now,
	}
	if err := s.saveUploadState(st); err != nil {
		return UploadStatus{}, false, err
	}
	return statusFromState(st), true, nil
}

// UploadStatus reports the committed resume point. When every byte is present
// but the object has not yet been published (for example the final response
// was lost), it runs verification and publication once and reports the object.
// A digest mismatch leaves the retained prefix in place and is reported as an
// incomplete status rather than an error so progress queries stay usable.
func (s *Store) UploadStatus(ctx context.Context, tenant, digest string) (UploadStatus, error) {
	if !ValidName(tenant) || !ValidDigest(digest) {
		return UploadStatus{}, ErrInvalid
	}
	if err := ctx.Err(); err != nil {
		return UploadStatus{}, err
	}
	mu := s.uploadLock(tenant, digest)
	mu.Lock()
	defer mu.Unlock()

	if fi, err := inspectRegular(s.objectPath(tenant, digest)); err == nil {
		return completeStatus(tenant, digest, fi.Size(), false), nil
	} else if !errors.Is(err, ErrNotFound) {
		return UploadStatus{}, err
	}
	st, err := s.loadUploadState(tenant, digest)
	if errors.Is(err, ErrNotFound) {
		return UploadStatus{}, ErrUploadUnknown
	}
	if err != nil {
		return UploadStatus{}, err
	}
	if err := s.recoverUploadTail(&st); err != nil {
		return UploadStatus{}, err
	}
	if st.Total > 0 && st.Received == st.Total {
		status, ferr := s.finalizeUploadLocked(ctx, &st)
		if ferr == nil {
			return status, nil
		}
	}
	return statusFromState(st), nil
}

// CompleteUpload verifies the assembled upload and publishes the object. It
// returns the concrete validation error (including ErrDigestMismatch) so the
// caller can report it; progress is never removed on failure.
func (s *Store) CompleteUpload(ctx context.Context, tenant, digest string) (UploadStatus, error) {
	if !ValidName(tenant) || !ValidDigest(digest) {
		return UploadStatus{}, ErrInvalid
	}
	mu := s.uploadLock(tenant, digest)
	mu.Lock()
	defer mu.Unlock()

	if fi, err := inspectRegular(s.objectPath(tenant, digest)); err == nil {
		return completeStatus(tenant, digest, fi.Size(), false), nil
	} else if !errors.Is(err, ErrNotFound) {
		return UploadStatus{}, err
	}
	st, err := s.loadUploadState(tenant, digest)
	if err != nil {
		return UploadStatus{}, err
	}
	if err := s.recoverUploadTail(&st); err != nil {
		return statusFromState(st), err
	}
	if st.Total <= 0 || st.Received < st.Total {
		return statusFromState(st), fmt.Errorf("%w: %d of %d bytes retained", ErrUploadIncomplete, st.Received, st.Total)
	}
	return s.finalizeUploadLocked(ctx, &st)
}

// AppendUpload appends one chunk at the committed offset. The offset gate is
// evaluated before any body byte is copied, so a wrong offset can never
// overwrite or extend the retained prefix.
func (s *Store) AppendUpload(ctx context.Context, tenant, digest string, opt AppendOptions, body io.Reader) (UploadStatus, error) {
	if !ValidName(tenant) || !ValidDigest(digest) || body == nil {
		return UploadStatus{}, ErrInvalid
	}
	if opt.Start < 0 || opt.ChunkLen < 0 || opt.Total < 0 || opt.ChunkLen > s.maxUpload {
		return UploadStatus{}, fmt.Errorf("%w: chunk bounds out of range", ErrUploadRange)
	}
	if opt.Total > 0 && opt.Start > opt.Total {
		return UploadStatus{}, fmt.Errorf("%w: start beyond total", ErrUploadRange)
	}
	if opt.ChunkLen > 0 && opt.Total > 0 && opt.Start+opt.ChunkLen > opt.Total {
		return UploadStatus{}, fmt.Errorf("%w: chunk extends beyond total", ErrUploadRange)
	}
	if err := ctx.Err(); err != nil {
		return UploadStatus{}, err
	}

	mu := s.uploadLock(tenant, digest)
	mu.Lock()
	defer mu.Unlock()

	// A completed object is authoritative: retries converge on the one object.
	if fi, err := inspectRegular(s.objectPath(tenant, digest)); err == nil {
		return completeStatus(tenant, digest, fi.Size(), false), nil
	} else if !errors.Is(err, ErrNotFound) {
		return UploadStatus{}, err
	}

	st, stateErr := s.loadUploadState(tenant, digest)
	if errors.Is(stateErr, ErrNotFound) {
		if opt.Start != 0 {
			zero := UploadStatus{Tenant: tenant, Digest: digest, Size: opt.Total}
			return zero, fmt.Errorf("%w: no retained prefix at offset %d", ErrOffsetMismatch, opt.Start)
		}
		if opt.Total <= 0 {
			return UploadStatus{}, fmt.Errorf("%w: declare the complete length with a range or begin request", ErrUploadRange)
		}
		if _, err := ensureDirectory(s.root, tenant, uploadDirName); err != nil {
			return UploadStatus{}, err
		}
		now := s.now().UTC()
		st = UploadState{
			Version:  uploadVersion,
			Tenant:   tenant,
			Digest:   digest,
			Total:    opt.Total,
			Received: 0,
			Created:  now,
			Updated:  now,
		}
		// Persist the zero-offset commit record before touching the part file so
		// even a crash during the very first chunk leaves a recoverable session.
		if err := s.saveUploadState(st); err != nil {
			return UploadStatus{}, err
		}
	} else if stateErr != nil {
		return UploadStatus{}, stateErr
	} else {
		if opt.Total != 0 && st.Total != 0 && opt.Total != st.Total {
			return statusFromState(st), fmt.Errorf("%w: declared %d but session has %d", ErrUploadTotal, opt.Total, st.Total)
		}
		if st.Total == 0 && opt.Total != 0 {
			st.Total = opt.Total
		}
		if err := s.recoverUploadTail(&st); err != nil {
			return statusFromState(st), err
		}
	}

	if opt.Start != st.Received {
		return statusFromState(st), fmt.Errorf("%w: server retains %d bytes, request starts at %d",
			ErrOffsetMismatch, st.Received, opt.Start)
	}
	if st.Total > 0 && st.Received >= st.Total {
		// Every byte is already committed; route through finalization.
		return s.finalizeUploadLocked(ctx, &st)
	}

	part := s.uploadPartPath(tenant, digest)
	f, err := os.OpenFile(part, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return statusFromState(st), err
	}
	if _, err := f.Seek(st.Received, io.SeekStart); err != nil {
		f.Close()
		return statusFromState(st), err
	}
	src := contextReader{ctx: ctx, src: body}
	buf := make([]byte, maxUploadBuffer)
	var written int64
	if opt.ChunkLen > 0 {
		written, err = io.CopyBuffer(f, io.LimitReader(src, opt.ChunkLen), buf)
	} else {
		written, err = io.CopyBuffer(f, src, buf)
	}
	if err != nil {
		// The chunk is incomplete in the part file but the state record still
		// points at the last committed offset; recovery trims the tail later.
		_ = f.Close()
		return statusFromState(st), err
	}
	if opt.ChunkLen > 0 && written != opt.ChunkLen {
		_ = f.Close()
		return statusFromState(st), fmt.Errorf("%w: body provided %d of %d bytes", ErrUploadRange, written, opt.ChunkLen)
	}
	if err := ctx.Err(); err != nil {
		_ = f.Close()
		return statusFromState(st), err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return statusFromState(st), err
	}
	if err := f.Close(); err != nil {
		return statusFromState(st), err
	}

	st.Received += written
	st.Updated = s.now().UTC()
	if st.Total > 0 && st.Received > st.Total {
		return statusFromState(st), ErrSize
	}
	if err := s.saveUploadState(st); err != nil {
		return statusFromState(st), err
	}

	if st.Total > 0 && st.Received == st.Total {
		return s.finalizeUploadLocked(ctx, &st)
	}
	return statusFromState(st), nil
}

// finalizeUploadLocked verifies the complete part and atomically publishes the
// object. The caller must hold the per-key upload lock. On digest mismatch the
// state and part are retained; on success the staging records are removed and
// exactly one object file exists at objects/<digest>.
func (s *Store) finalizeUploadLocked(ctx context.Context, st *UploadState) (UploadStatus, error) {
	if err := ctx.Err(); err != nil {
		return statusFromState(*st), err
	}
	part := s.uploadPartPath(st.Tenant, st.Digest)
	fi, err := os.Lstat(part)
	if err != nil {
		return statusFromState(*st), err
	}
	if !fi.Mode().IsRegular() || fi.Size() != st.Total || st.Total < 0 {
		return statusFromState(*st), fmt.Errorf("%w: assembled part size is inconsistent", ErrCorrupt)
	}
	sum, err := hashFileSHA256(part)
	if err != nil {
		return statusFromState(*st), err
	}
	if hex.EncodeToString(sum) != st.Digest {
		return statusFromState(*st), fmt.Errorf("%w: computed %s", ErrDigestMismatch, hex.EncodeToString(sum))
	}

	// A resume-only tenant may not have an objects directory yet.
	if _, err := ensureDirectory(s.root, st.Tenant, "objects"); err != nil {
		return statusFromState(*st), err
	}

	target := s.objectPath(st.Tenant, st.Digest)
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, err := inspectRegular(target); err == nil {
		if existing.Size() != st.Total {
			return statusFromState(*st), fmt.Errorf("%w: published object has conflicting size", ErrCorrupt)
		}
		// Same digest and size means identical content; the retry must not
		// create a second object. Drop the staging copy and report existing.
		s.removeStaging(st)
		return completeStatus(st.Tenant, st.Digest, existing.Size(), false), nil
	} else if !errors.Is(err, ErrNotFound) {
		return statusFromState(*st), err
	}
	if err := ctx.Err(); err != nil {
		return statusFromState(*st), err
	}
	if err := os.Rename(part, target); err != nil {
		return statusFromState(*st), err
	}
	if err := syncDir(s.objectDir(st.Tenant)); err != nil {
		return statusFromState(*st), err
	}
	// The part is gone (renamed); remove the commit record and sync the upload
	// directory so the staging namespace is empty for this digest.
	if err := os.Remove(s.uploadStatePath(st.Tenant, st.Digest)); err != nil && !os.IsNotExist(err) {
		return completeStatus(st.Tenant, st.Digest, st.Total, true), err
	}
	_ = syncDir(s.uploadDirectory(st.Tenant))
	return completeStatus(st.Tenant, st.Digest, st.Total, true), nil
}

func (s *Store) removeStaging(st *UploadState) {
	_ = os.Remove(s.uploadPartPath(st.Tenant, st.Digest))
	_ = os.Remove(s.uploadStatePath(st.Tenant, st.Digest))
	_ = syncDir(s.uploadDirectory(st.Tenant))
}

func hashFileSHA256(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.CopyBuffer(h, f, make([]byte, maxUploadBuffer)); err != nil {
		return nil, err
	}
	return h.Sum(nil), nil
}

// AbortUpload discards a retained resumable upload. The published object, if
// any, is never touched.
func (s *Store) AbortUpload(tenant, digest string) error {
	if !ValidName(tenant) || !ValidDigest(digest) {
		return ErrInvalid
	}
	mu := s.uploadLock(tenant, digest)
	mu.Lock()
	defer mu.Unlock()
	changed := false
	for _, p := range []string{s.uploadPartPath(tenant, digest), s.uploadStatePath(tenant, digest)} {
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			return err
		} else if err == nil {
			changed = true
		}
	}
	if changed {
		return syncDir(s.uploadDirectory(tenant))
	}
	return nil
}

// SweepUploadTemps removes only orphaned state-write temp files from upload
// directories. Committed parts and state records are retained across restarts.
func (s *Store) sweepUploadTemps(ctx context.Context) (int64, int64, error) {
	var files, bytes int64
	err := listBatches(ctx, s.root, func(entry os.DirEntry) (bool, error) {
		if !entry.IsDir() || !ValidName(entry.Name()) {
			return true, nil
		}
		dir := s.uploadDirectory(entry.Name())
		_, statErr := os.Stat(dir)
		if os.IsNotExist(statErr) {
			return true, nil
		}
		if statErr != nil {
			return false, statErr
		}
		err := listBatches(ctx, dir, func(e os.DirEntry) (bool, error) {
			name := e.Name()
			if !strings.HasPrefix(name, uploadStateTempPrefix) {
				return true, nil
			}
			if e.Type()&os.ModeType != 0 {
				return true, nil
			}
			fi, err := e.Info()
			if os.IsNotExist(err) {
				return true, nil
			}
			if err != nil {
				return false, err
			}
			if !fi.Mode().IsRegular() {
				return true, nil
			}
			if err := os.Remove(filepath.Join(dir, name)); err != nil {
				if os.IsNotExist(err) {
					return true, nil
				}
				return false, err
			}
			files++
			bytes += fi.Size()
			return true, nil
		})
		return true, err
	})
	return files, bytes, err
}
