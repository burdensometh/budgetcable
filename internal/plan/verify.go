package plan

import (
	"context"
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type CheckState string

const (
	Healthy       CheckState = "healthy"
	MissingObject CheckState = "missing_object"
	WrongSize     CheckState = "wrong_size"
	WrongDigest   CheckState = "wrong_digest"
	ReadFailure   CheckState = "read_failure"
	Unchecked     CheckState = "unchecked"
)

// ImplicitProgress names the run used when a request omits a progress token.
// Consecutive bounded requests on the same plan version continue this run,
// walking past previously checked objects instead of restarting at the first.
const ImplicitProgress = "auto"

const (
	// maxProgressBytes bounds a persisted checkpoint; one ObjectCheck per unique
	// object stays well below it for MaxSegments.
	maxProgressBytes = 2 << 20
	// verifyStateVersion labels the on-disk checkpoint layout.
	verifyStateVersion = 1
)

var (
	// ErrProgressConflict means the checkpoint names a different plan version.
	// The caller must start a new progress token rather than inherit old work.
	ErrProgressConflict = errors.New("progress checkpoint belongs to another plan version")
	// ErrProgressInvalid means the checkpoint cannot be trusted.
	ErrProgressInvalid = errors.New("progress checkpoint is unusable")
)

type VerifyOptions struct {
	Digest      bool
	ByteBudget  int64
	ObjectLimit int
	// Progress names a resumable run. Empty selects ImplicitProgress.
	Progress string
}

type ObjectCheck struct {
	Digest        string     `json:"digest"`
	RequiredBytes int64      `json:"required_bytes"`
	ActualBytes   int64      `json:"actual_bytes"`
	Segments      int        `json:"segments"`
	CheckedBytes  int64      `json:"checked_bytes"`
	ReadBytes     int64      `json:"read_bytes,omitempty"`
	State         CheckState `json:"state"`
	Computed      string     `json:"computed_digest,omitempty"`
}

type Verification struct {
	Tenant         string        `json:"tenant"`
	Plan           string        `json:"plan"`
	Identity       string        `json:"identity"`
	Progress       string        `json:"progress"`
	Resumed        bool          `json:"resumed"`
	Attempt        int           `json:"attempt"`
	Started        time.Time     `json:"started"`
	Finished       time.Time     `json:"finished"`
	LogicalBytes   int64         `json:"logical_bytes"`
	UniqueObjects  int           `json:"unique_objects"`
	CheckedObjects int           `json:"checked_objects"`
	CheckedBytes   int64         `json:"checked_bytes"`
	Results        []ObjectCheck `json:"results"`
	DigestMode     bool          `json:"digest_mode"`
	Healthy        bool          `json:"healthy"`
	Complete       bool          `json:"complete"`
}

func collectRequirements(m Manifest) []ObjectCheck {
	indexes := make(map[string]int)
	objects := make([]ObjectCheck, 0, min(128, len(m.Segments)))
	for _, part := range m.Segments {
		idx, ok := indexes[part.Object]
		if !ok {
			idx = len(objects)
			indexes[part.Object] = idx
			objects = append(objects, ObjectCheck{Digest: part.Object, State: Unchecked})
		}
		target := &objects[idx]
		target.RequiredBytes = max(target.RequiredBytes, part.Offset+part.Length)
		target.Segments++
	}
	return objects
}

// cursor is the resumable position within one object's digest read. Bytes is
// the count already folded into Hash; Hash is the marshaled SHA-256 midstate,
// so a later request seeks to Bytes and continues instead of re-reading.
type cursor struct {
	Bytes int64  `json:"bytes"`
	Size  int64  `json:"size"`
	Hash  string `json:"hash,omitempty"`
}

type pendingObject struct {
	Digest string `json:"digest"`
	Cursor cursor `json:"cursor"`
}

// checkpoint is durable progress for one (tenant, plan, progress) run. Settled
// holds objects that already reached a verdict; those entries survive any
// later missing or corrupt object and are replayed on the next request.
type checkpoint struct {
	Version    int            `json:"version"`
	Identity   string         `json:"identity"`
	DigestMode bool           `json:"digest_mode"`
	Settled    []ObjectCheck  `json:"settled,omitempty"`
	Pending    *pendingObject `json:"pending,omitempty"`
	Attempts   int            `json:"attempts"`
	Updated    time.Time      `json:"updated_at"`
}

func (s *Store) Verify(ctx context.Context, tenant, name, guard string, opts VerifyOptions) (Verification, error) {
	if opts.ObjectLimit < 1 || opts.ObjectLimit > MaxSegments || opts.ByteBudget < 0 ||
		opts.ByteBudget > MaxArtifactBytes {
		return Verification{}, ErrInvalid
	}
	progress := opts.Progress
	explicit := progress != ""
	if explicit {
		if !ValidProgressID(progress) {
			return Verification{}, ErrInvalid
		}
	} else {
		progress = ImplicitProgress
	}
	start := s.now().UTC()
	m, err := s.Get(tenant, name)
	if err != nil {
		return Verification{}, err
	}
	if guard != "" && guard != m.ETag() {
		return Verification{}, ErrConflict
	}
	objects := collectRequirements(m)

	unlock := s.lockProgress(tenant + "\x00" + name + "\x00" + progress)
	defer unlock()

	cp, resumed, err := s.loadCheckpoint(tenant, name, progress)
	if err != nil {
		return Verification{}, err
	}
	// Any mismatch means the stored run was checked against another artifact
	// (plan identity, digest mode, or a reordered/replaced segment). A named
	// token must not silently inherit such results, while the implicit run
	// simply starts a fresh pass over the current version.
	if resumed && (cp.Identity != m.Identity || cp.DigestMode != opts.Digest || !fitsManifest(cp, objects)) {
		if explicit {
			return Verification{}, ErrProgressConflict
		}
		cp, resumed = checkpoint{Version: verifyStateVersion, Identity: m.Identity, DigestMode: opts.Digest}, false
	}
	if resumed && len(cp.Settled) >= len(objects) && cp.Pending == nil {
		// A finished run is not replayed from cache: a source may have changed
		// on disk since, so a retry restarts a fresh pass over the same version.
		cp, resumed = checkpoint{Version: verifyStateVersion, Identity: m.Identity, DigestMode: opts.Digest}, false
	}
	if len(cp.Settled) > len(objects) {
		return Verification{}, ErrProgressInvalid
	}
	if resumed && len(cp.Settled) == len(objects) && cp.Pending != nil {
		return Verification{}, ErrProgressInvalid
	}
	cp.Attempts++

	report := Verification{
		Tenant: tenant, Plan: name, Identity: m.Identity, Progress: progress,
		Resumed: resumed, Attempt: cp.Attempts, Started: start,
		LogicalBytes: m.Size, UniqueObjects: len(objects), DigestMode: opts.Digest,
	}
	report.CheckedObjects = len(cp.Settled)
	report.CheckedBytes = settledBytes(cp.Settled)
	report.Healthy = settledHealthy(cp.Settled)
	report.Complete = len(cp.Settled) >= len(objects)

	// Show the settled prefix, the in-flight object, and the objects this
	// request may still reach. Anything past the budget stays Unchecked.
	display := min(len(objects), len(cp.Settled)+opts.ObjectLimit)
	report.Results = make([]ObjectCheck, 0, display)
	for i := 0; i < display; i++ {
		obj := ObjectCheck{Digest: objects[i].Digest, State: Unchecked}
		obj.RequiredBytes = objects[i].RequiredBytes
		obj.Segments = objects[i].Segments
		switch {
		case i < len(cp.Settled):
			obj = cp.Settled[i]
		case i == len(cp.Settled) && cp.Pending != nil && cp.Pending.Digest == objects[i].Digest:
			obj.ReadBytes = cp.Pending.Cursor.Bytes
			obj.ActualBytes = cp.Pending.Cursor.Size
		}
		report.Results = append(report.Results, obj)
	}

	if report.Complete {
		report.Finished = s.now().UTC()
		return report, nil
	}

	var buf []byte
	if opts.Digest {
		buf = make([]byte, maxUploadBuffer)
	}
	var spent int64
	for i := len(cp.Settled); i < display; i++ {
		if err := ctx.Err(); err != nil {
			_ = s.saveCheckpoint(tenant, name, progress, m, opts.Digest, cp)
			return Verification{}, err
		}
		item := &report.Results[i]
		pending := &pendingObject{Digest: item.Digest}
		if cp.Pending != nil && cp.Pending.Digest == item.Digest {
			pending = cp.Pending
		}
		remaining := opts.ByteBudget - spent
		if remaining < 0 {
			remaining = 0
		}
		consumed, done, err := s.verifyObject(ctx, tenant, item, opts.Digest, remaining, buf, pending)
		spent += consumed
		if err != nil {
			if pending.Cursor.Bytes > 0 || pending.Cursor.Size > 0 {
				cp.Pending = pending
			}
			_ = s.saveCheckpoint(tenant, name, progress, m, opts.Digest, cp)
			return Verification{}, err
		}
		if !done {
			// Budget ended mid-object; keep its midstate so the next request
			// with this progress continues from the exact byte.
			cp.Pending = pending
			_ = s.saveCheckpoint(tenant, name, progress, m, opts.Digest, cp)
			report.CheckedObjects = len(cp.Settled)
			report.CheckedBytes = settledBytes(cp.Settled)
			report.Healthy = settledHealthy(cp.Settled)
			report.Complete = false
			report.Finished = s.now().UTC()
			return report, nil
		}
		cp.Settled = append(cp.Settled, *item)
		cp.Pending = nil
	}
	if err := s.saveCheckpoint(tenant, name, progress, m, opts.Digest, cp); err != nil {
		return Verification{}, err
	}
	report.CheckedObjects = len(cp.Settled)
	report.CheckedBytes = settledBytes(cp.Settled)
	report.Healthy = settledHealthy(cp.Settled)
	report.Complete = len(cp.Settled) >= len(objects)
	report.Finished = s.now().UTC()
	return report, nil
}

func settledBytes(settled []ObjectCheck) int64 {
	var total int64
	for _, obj := range settled {
		total += obj.CheckedBytes
	}
	return total
}

func settledHealthy(settled []ObjectCheck) bool {
	for _, obj := range settled {
		if obj.State != Healthy {
			return false
		}
	}
	return true
}

// fitsManifest reports whether a stored run's settled prefix and in-flight
// object still line up with the current manifest's unique objects.
func fitsManifest(cp checkpoint, objects []ObjectCheck) bool {
	if len(cp.Settled) > len(objects) {
		return false
	}
	for i := range cp.Settled {
		if cp.Settled[i].Digest != objects[i].Digest || cp.Settled[i].State == Unchecked {
			return false
		}
	}
	if cp.Pending != nil {
		if len(cp.Settled) >= len(objects) {
			return false
		}
		if cp.Pending.Digest != objects[len(cp.Settled)].Digest {
			return false
		}
	}
	return true
}

// verifyObject checks one object, spending at most budget bytes. It returns
// done=false with the cursor advanced when the budget ran out mid-object; the
// next request with the same progress seeks to the saved midstate.
func (s *Store) verifyObject(ctx context.Context, tenant string, item *ObjectCheck, digest bool,
	budget int64, buf []byte, pending *pendingObject) (int64, bool, error) {
	if !digest {
		obj, err := s.StatObject(tenant, item.Digest)
		if err != nil {
			item.State = verifyError(err)
		} else {
			item.ActualBytes = obj.Size
			if obj.Size < item.RequiredBytes {
				item.State = WrongSize
			} else {
				item.State = Healthy
			}
		}
		return 0, true, nil
	}
	f, size, err := s.OpenObject(tenant, item.Digest)
	if err != nil {
		item.State = verifyError(err)
		return 0, true, nil
	}
	defer f.Close()
	item.ActualBytes = size
	if size < item.RequiredBytes {
		item.State = WrongSize
		return 0, true, nil
	}
	if pending.Cursor.Size != 0 && pending.Cursor.Size != size {
		// The source changed size since the checkpoint; restart this object.
		pending.Cursor = cursor{Size: size}
	}
	if pending.Cursor.Size == 0 {
		pending.Cursor.Size = size
	}
	left := size - pending.Cursor.Bytes
	if left < 0 {
		left = 0
	}
	if left > budget {
		left = budget
	}
	if left == 0 && size > 0 {
		// Zero budget (or a checkpoint exactly at EOF of a nonempty source)
		// with no progress to make: keep the cursor and report it unchecked.
		item.ReadBytes = pending.Cursor.Bytes
		return 0, false, nil
	}
	hash, err := resumeHash(pending.Cursor)
	if err != nil {
		item.State = ReadFailure
		return 0, true, nil
	}
	if pending.Cursor.Bytes > 0 {
		if _, err := f.Seek(pending.Cursor.Bytes, io.SeekStart); err != nil {
			item.State = ReadFailure
			return 0, true, nil
		}
	}
	n, copyErr := io.CopyBuffer(hash, io.LimitReader(contextReader{ctx, f}, left), buf)
	pending.Cursor.Bytes += n
	item.ReadBytes = pending.Cursor.Bytes
	consumed := n
	if err := ctx.Err(); err != nil {
		if state, serr := hashMarshal(hash); serr == nil {
			pending.Cursor.Hash = state
		}
		return consumed, false, err
	}
	if copyErr != nil {
		item.State = ReadFailure
		item.CheckedBytes = n
		return consumed, true, nil
	}
	if pending.Cursor.Bytes < size {
		state, err := hashMarshal(hash)
		if err != nil {
			item.State = ReadFailure
			return consumed, true, nil
		}
		pending.Cursor.Hash = state
		return consumed, false, nil
	}
	stat, err := f.Stat()
	if err != nil || stat.Size() != size {
		item.State = ReadFailure
		item.CheckedBytes = n
		return consumed, true, nil
	}
	pending.Cursor.Hash = ""
	item.Computed = hex.EncodeToString(hash.Sum(nil))
	item.CheckedBytes = size
	pending.Cursor = cursor{Size: size, Bytes: size}
	if item.Digest != item.Computed {
		item.State = WrongDigest
		return consumed, true, nil
	}
	item.State = Healthy
	return consumed, true, nil
}

type shaHash interface {
	io.Writer
	Sum([]byte) []byte
}

func resumeHash(c cursor) (shaHash, error) {
	h := sha256.New()
	if c.Bytes == 0 && c.Hash == "" {
		return h, nil
	}
	state, err := hex.DecodeString(c.Hash)
	if err != nil {
		return nil, ErrProgressInvalid
	}
	if err := h.(encoding.BinaryUnmarshaler).UnmarshalBinary(state); err != nil {
		return nil, ErrProgressInvalid
	}
	return h, nil
}

func hashMarshal(h shaHash) (string, error) {
	state, err := h.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(state), nil
}

func verifyError(err error) CheckState {
	if errors.Is(err, ErrNotFound) || os.IsNotExist(err) {
		return MissingObject
	}
	return ReadFailure
}

func ValidProgressID(s string) bool {
	return validProgressToken(s) && s != ImplicitProgress
}

func validProgressToken(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_' {
			continue
		}
		return false
	}
	return true
}

func (s *Store) progressPath(tenant, name, progress string) string {
	return filepath.Join(s.root, tenant, "verify", name, progress+".json")
}

func (s *Store) loadCheckpoint(tenant, name, progress string) (checkpoint, bool, error) {
	path := s.progressPath(tenant, name, progress)
	fi, err := inspectRegular(path)
	if errors.Is(err, ErrNotFound) {
		return checkpoint{}, false, nil
	}
	if err != nil {
		return checkpoint{}, false, err
	}
	if fi.Size() > maxProgressBytes {
		return checkpoint{}, false, ErrProgressInvalid
	}
	file, err := os.Open(path)
	if err != nil {
		return checkpoint{}, false, err
	}
	defer file.Close()
	var cp checkpoint
	dec := json.NewDecoder(io.LimitReader(file, maxProgressBytes+1))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cp); err != nil {
		return checkpoint{}, false, ErrProgressInvalid
	}
	if cp.Version != verifyStateVersion || cp.Attempts < 0 || len(cp.Settled) > MaxSegments {
		return checkpoint{}, false, ErrProgressInvalid
	}
	return cp, true, nil
}

func (s *Store) saveCheckpoint(tenant, name, progress string, m Manifest, digest bool, cp checkpoint) error {
	cp.Version = verifyStateVersion
	cp.Identity = m.Identity
	cp.DigestMode = digest
	cp.Updated = s.now().UTC()
	data, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	if len(data) > maxProgressBytes {
		return ErrProgressInvalid
	}
	dir, err := ensureDirectory(s.root, tenant, "verify", name)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := os.CreateTemp(dir, ".verify-*.tmp")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	defer f.Close()
	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.progressPath(tenant, name, progress)); err != nil {
		return err
	}
	return syncDir(dir)
}

// DeleteProgress removes a saved run, which lets a caller start a fresh audit
// of the same plan version under the same token.
func (s *Store) DeleteProgress(tenant, name, progress string) error {
	if !ValidName(tenant) || !ValidName(name) || !validProgressToken(progress) {
		return ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	err := os.Remove(s.progressPath(tenant, name, progress))
	if errors.Is(err, os.ErrNotExist) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	return syncDir(filepath.Dir(s.progressPath(tenant, name, progress)))
}

func (s *Store) lockProgress(key string) func() {
	s.verifyMu.Lock()
	if s.verifyLocks == nil {
		s.verifyLocks = make(map[string]*sync.Mutex)
	}
	mu, ok := s.verifyLocks[key]
	if !ok {
		mu = &sync.Mutex{}
		s.verifyLocks[key] = mu
	}
	s.verifyMu.Unlock()
	mu.Lock()
	return mu.Unlock
}
