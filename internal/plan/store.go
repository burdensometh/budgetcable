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
	"sort"
	"strings"
	"sync"
	"time"
)

const maxUploadBuffer = 64 << 10

type Store struct {
	root      string
	maxUpload int64
	now       func() time.Time
	mu        sync.RWMutex
}

func Open(root string, maxUpload int64) (*Store, error) {
	if root == "" || maxUpload <= 0 || maxUpload > MaxArtifactBytes {
		return nil, fmt.Errorf("%w: bad store configuration", ErrInvalid)
	}
	absolute, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(absolute, 0700); err != nil {
		return nil, err
	}
	return &Store{root: absolute, maxUpload: maxUpload, now: time.Now}, nil
}

func (s *Store) MaxUpload() int64 {
	return s.maxUpload
}

func (s *Store) objectDir(tenant string) string {
	return filepath.Join(s.root, tenant, "objects")
}

func (s *Store) manifestDir(tenant string) string {
	return filepath.Join(s.root, tenant, "plans")
}

func (s *Store) objectPath(tenant, digest string) string {
	return filepath.Join(s.objectDir(tenant), digest)
}

func (s *Store) path(tenant, name string) string {
	return filepath.Join(s.manifestDir(tenant), name+".json")
}

func (s *Store) tombstonePath(tenant, name string) string {
	return filepath.Join(s.manifestDir(tenant), name+".tomb")
}

type contextReader struct {
	ctx context.Context
	src io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.src.Read(p)
}

func (s *Store) PutObject(ctx context.Context, tenant, digest string, body io.Reader, length int64) (Object, error) {
	if !ValidName(tenant) || !ValidDigest(digest) || body == nil || length < -1 {
		return Object{}, ErrInvalid
	}
	if length > s.maxUpload {
		return Object{}, ErrSize
	}
	dir, err := ensureDirectory(s.root, tenant, "objects")
	if err != nil {
		return Object{}, err
	}
	file, err := os.CreateTemp(dir, ".upload-*.tmp")
	if err != nil {
		return Object{}, err
	}
	name := file.Name()
	defer os.Remove(name)
	defer file.Close()

	hasher := sha256.New()
	limited := io.LimitReader(contextReader{ctx, body}, s.maxUpload+1)
	written, err := io.CopyBuffer(io.MultiWriter(file, hasher), limited, make([]byte, maxUploadBuffer))
	if err != nil {
		return Object{}, err
	}
	if err := ctx.Err(); err != nil {
		return Object{}, err
	}
	if written > s.maxUpload || length >= 0 && written != length {
		return Object{}, ErrSize
	}
	if hex.EncodeToString(hasher.Sum(nil)) != digest {
		return Object{}, fmt.Errorf("%w: body digest mismatch", ErrInvalid)
	}
	if err := file.Sync(); err != nil {
		return Object{}, err
	}
	if err := file.Close(); err != nil {
		return Object{}, err
	}

	path := s.objectPath(tenant, digest)
	s.mu.Lock()
	defer s.mu.Unlock()
	if stat, err := inspectRegular(path); err == nil {
		if stat.Size() != written {
			return Object{}, ErrCorrupt
		}
		return Object{Digest: digest, Size: written}, syncDir(dir)
	} else if !errors.Is(err, ErrNotFound) {
		return Object{}, err
	}
	if err := ctx.Err(); err != nil {
		return Object{}, err
	}
	if err := os.Rename(name, path); err != nil {
		return Object{}, err
	}
	if err := syncDir(dir); err != nil {
		return Object{}, err
	}
	return Object{Digest: digest, Size: written, Created: true}, nil
}

func inspectRegular(path string) (os.FileInfo, error) {
	fi, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, ErrCorrupt
	}
	return fi, nil
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func (s *Store) StatObject(tenant, digest string) (Object, error) {
	if !ValidName(tenant) || !ValidDigest(digest) {
		return Object{}, ErrInvalid
	}
	fi, err := inspectRegular(s.objectPath(tenant, digest))
	if err != nil {
		return Object{}, err
	}
	return Object{Digest: digest, Size: fi.Size()}, nil
}

func (s *Store) OpenObject(tenant, digest string) (*os.File, int64, error) {
	object, err := s.StatObject(tenant, digest)
	if err != nil {
		return nil, 0, err
	}
	f, err := os.Open(s.objectPath(tenant, digest))
	if err != nil {
		return nil, 0, err
	}
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, 0, err
	}
	if !fi.Mode().IsRegular() || fi.Size() != object.Size {
		f.Close()
		return nil, 0, ErrCorrupt
	}
	return f, fi.Size(), nil
}

func readManifest(path, tenant, name string) (Manifest, error) {
	fi, err := inspectRegular(path)
	if err != nil {
		return Manifest{}, err
	}
	if fi.Size() > MaxManifestBytes {
		return Manifest{}, ErrCorrupt
	}
	file, err := os.Open(path)
	if err != nil {
		return Manifest{}, err
	}
	defer file.Close()
	reader := json.NewDecoder(io.LimitReader(file, MaxManifestBytes+1))
	reader.DisallowUnknownFields()
	var m Manifest
	if err := reader.Decode(&m); err != nil {
		return Manifest{}, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	var extra any
	if err := reader.Decode(&extra); err != io.EOF {
		return Manifest{}, fmt.Errorf("%w: extra plan content", ErrCorrupt)
	}
	if err := validateManifest(m, tenant, name); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

func (s *Store) Get(tenant, name string) (Manifest, error) {
	if !ValidName(tenant) || !ValidName(name) {
		return Manifest{}, ErrInvalid
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return readManifest(s.path(tenant, name), tenant, name)
}

func (s *Store) checkObjects(ctx context.Context, m Manifest) error {
	sizes := make(map[string]int64)
	for idx, p := range m.Segments {
		if err := ctx.Err(); err != nil {
			return err
		}
		size, known := sizes[p.Object]
		if !known {
			object, err := s.StatObject(m.Tenant, p.Object)
			if err != nil {
				return fmt.Errorf("segment %d: %w", idx, err)
			}
			size = object.Size
			sizes[p.Object] = size
		}
		if p.Offset+p.Length > size {
			return fmt.Errorf("%w: segment %d beyond end of object", ErrInvalid, idx)
		}
	}
	return nil
}

func (s *Store) Publish(ctx context.Context, tenant string, d Draft) (Manifest, bool, error) {
	m, err := newManifest(tenant, d, s.now())
	if err != nil {
		return Manifest{}, false, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	dir := s.manifestDir(tenant)
	path := s.path(tenant, d.Name)
	if previous, err := readManifest(path, tenant, d.Name); err == nil {
		if previous.Identity != m.Identity {
			return Manifest{}, false, ErrConflict
		}
		return previous, false, syncDir(dir)
	} else if !errors.Is(err, ErrNotFound) {
		return Manifest{}, false, err
	}
	// The name was previously removed. A different identity reusing it must be
	// stamped past the removed version's second so second-resolution HTTP date
	// validators can tell the new bytes from the ones clients may still cache.
	tombPath := s.tombstonePath(tenant, d.Name)
	if t, err := readTombstone(tombPath, tenant, d.Name); err == nil {
		if t.Identity != m.Identity {
			m.PublishedAt = successorTime(s.now(), t.PublishedAt)
		}
	} else if !errors.Is(err, ErrNotFound) {
		return Manifest{}, false, err
	}
	if err := s.checkObjects(ctx, m); err != nil {
		return Manifest{}, false, err
	}
	if _, err := ensureDirectory(s.root, tenant, "plans"); err != nil {
		return Manifest{}, false, err
	}
	if err := writeManifest(ctx, dir, path, m); err != nil {
		return Manifest{}, false, err
	}
	if err := removeFile(tombPath, dir); err != nil {
		return Manifest{}, false, err
	}
	return m, true, nil
}

func writeManifest(ctx context.Context, dir, path string, m Manifest) error {
	f, err := os.CreateTemp(dir, ".manifest-*.tmp")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	defer f.Close()
	encoder := json.NewEncoder(f)
	if err := encoder.Encode(m); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return err
	}
	return syncDir(dir)
}

// successorTime keeps replacement exports distinguishable through the
// one-second resolution of HTTP date validators. A removed version's
// tombstone forces the replacement into a later whole second; otherwise the
// supplied wall-clock time is used unchanged.
func successorTime(now, removedAt time.Time) time.Time {
	now = now.UTC()
	if removedAt.IsZero() {
		return now
	}
	limit := removedAt.UTC().Truncate(time.Second).Add(time.Second)
	if now.Before(limit) {
		return limit
	}
	return now
}

func readTombstone(path, tenant, name string) (Tombstone, error) {
	fi, err := inspectRegular(path)
	if err != nil {
		return Tombstone{}, err
	}
	if fi.Size() > MaxManifestBytes {
		return Tombstone{}, ErrCorrupt
	}
	file, err := os.Open(path)
	if err != nil {
		return Tombstone{}, err
	}
	defer file.Close()
	var t Tombstone
	if err := json.NewDecoder(io.LimitReader(file, MaxManifestBytes+1)).Decode(&t); err != nil {
		return Tombstone{}, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	if t.Tenant != tenant || t.Name != name || !ValidDigest(t.Identity) ||
		t.PublishedAt.IsZero() || t.RemovedAt.IsZero() {
		return Tombstone{}, fmt.Errorf("%w: tombstone header", ErrCorrupt)
	}
	return t, nil
}

func writeTombstone(ctx context.Context, dir, path string, t Tombstone) error {
	f, err := os.CreateTemp(dir, ".manifest-*.tmp")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	defer f.Close()
	if err := json.NewEncoder(f).Encode(t); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return err
	}
	return syncDir(dir)
}

func removeFile(path, dir string) error {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return syncDir(dir)
}

func (s *Store) Delete(tenant, name, etag string) error {
	if !ValidName(tenant) || !ValidName(name) || etag == "" {
		return ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	dir := s.manifestDir(tenant)
	path := s.path(tenant, name)
	m, err := readManifest(path, tenant, name)
	if err != nil {
		return err
	}
	if m.ETag() != etag {
		return ErrConflict
	}
	// Persist the removed version before its manifest disappears so a
	// same-second replacement can be forced into a distinguishable second.
	tomb := Tombstone{
		Tenant: tenant, Name: name, Identity: m.Identity,
		PublishedAt: m.PublishedAt, RemovedAt: s.now().UTC(),
	}
	if err := writeTombstone(context.Background(), dir, s.tombstonePath(tenant, name), tomb); err != nil {
		return err
	}
	return removeFile(path, dir)
}

func (s *Store) List(tenant, after string, limit int) (Page, error) {
	page := Page{Items: make([]Summary, 0)}
	if !ValidName(tenant) || after != "" && !ValidName(after) ||
		limit < 1 || limit > MaxIndexPage {
		return page, ErrInvalid
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	entries, err := os.ReadDir(s.manifestDir(tenant))
	if os.IsNotExist(err) {
		return page, nil
	}
	if err != nil {
		return page, err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		name := strings.TrimSuffix(e.Name(), ".json")
		if e.Name() == name || !ValidName(name) || name <= after {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		if len(page.Items) == limit {
			page.Next = page.Items[len(page.Items)-1].Name
			break
		}
		manifest, err := readManifest(s.path(tenant, name), tenant, name)
		if err != nil {
			return Page{}, err
		}
		page.Items = append(page.Items, manifest.Summary())
	}
	return page, nil
}
