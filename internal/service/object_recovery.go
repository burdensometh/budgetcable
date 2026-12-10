package service

import (
	"os"

	"budgetcable/internal/cursor"
	"budgetcable/internal/objectguard"
)

// fencedObject binds an open object file to the generation it was opened
// against. After online recovery commits a replacement for the same identity,
// ReadAt on a stale handle fails with objectguard.ErrReplaced instead of
// returning bytes from the superseded (possibly corrupted) inode.
type fencedObject struct {
	*os.File
	guard *objectguard.Guard
	key   string
	gen   uint64
}

func (f *fencedObject) ReadAt(p []byte, off int64) (int, error) {
	if f.guard.Generation(f.key) != f.gen {
		return 0, objectguard.ErrReplaced
	}
	return f.File.ReadAt(p, off)
}

// openFencedObject opens one object for export reads and attaches the
// per-identity generation fence used by online recovery.
func (s *Service) openFencedObject(tenant, digest string) (cursor.ReadCloserAt, int64, error) {
	f, size, err := s.store.OpenObject(tenant, digest)
	if err != nil {
		return nil, 0, err
	}
	key := objectguard.KeyName(tenant, digest)
	guard := s.store.Guard()
	return &fencedObject{
		File:  f,
		guard: guard,
		key:   key,
		gen:   guard.Generation(key),
	}, size, nil
}
