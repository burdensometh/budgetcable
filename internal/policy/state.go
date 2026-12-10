package policy

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const (
	stateVersion   = 1
	maxHistory     = 256
	maxStateBytes  = int64(64 << 20)
	stateDirectory = ".policy"
	stateFileName  = "state.json"
	stateFileMode  = 0600
	stateDirMode   = 0700
)

// StateStore keeps the applied policy and its bounded revision history in a
// single JSON document below the application data directory.
type StateStore struct {
	root string
	dir  string
}

type diskState struct {
	Version int        `json:"version"`
	Current Snapshot   `json:"current"`
	History []Snapshot `json:"history"`
}

func OpenState(root string) (*StateStore, error) {
	if root == "" {
		return nil, fmt.Errorf("%w: empty policy state directory", ErrInvalid)
	}
	absolute, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	fi, err := os.Lstat(absolute)
	if err != nil {
		return nil, err
	}
	if !fi.IsDir() {
		return nil, fmt.Errorf("%w: policy state root must be a directory", ErrInvalid)
	}
	return &StateStore{root: absolute, dir: filepath.Join(absolute, stateDirectory)}, nil
}

// Load returns the snapshots in ascending revision order, with the current
// snapshot last. A missing file reports found=false so the caller can bootstrap
// from its startup configuration.
func (s *StateStore) Load() ([]Snapshot, bool, error) {
	path := filepath.Join(s.dir, stateFileName)
	fi, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	if !fi.Mode().IsRegular() {
		return nil, false, fmt.Errorf("%w: policy state must be a regular file", ErrCorrupt)
	}
	if fi.Size() > maxStateBytes {
		return nil, false, fmt.Errorf("%w: policy state exceeds size limit", ErrCorrupt)
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, false, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxStateBytes+1))
	if err != nil {
		return nil, false, err
	}
	if int64(len(raw)) > maxStateBytes {
		return nil, false, fmt.Errorf("%w: policy state exceeds size limit", ErrCorrupt)
	}
	var doc diskState
	if err := decodeStrict(raw, &doc); err != nil {
		return nil, false, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	history, err := validateState(doc)
	if err != nil {
		return nil, false, err
	}
	return history, true, nil
}

// Save atomically replaces the persisted state. The caller holds the exclusive
// store lock, so there is a single writer. A crash leaves either the previous
// complete document or the new complete document in place.
func (s *StateStore) Save(history []Snapshot) error {
	if len(history) == 0 || len(history) > maxHistory {
		return fmt.Errorf("%w: invalid policy history", ErrPersist)
	}
	doc := diskState{Version: stateVersion, Current: history[len(history)-1], History: history}
	raw, err := json.Marshal(doc)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrPersist, err)
	}
	if int64(len(raw)) > maxStateBytes {
		return fmt.Errorf("%w: policy state exceeds size limit", ErrPersist)
	}
	created := false
	switch err := os.Mkdir(s.dir, stateDirMode); {
	case err == nil:
		created = true
	case errors.Is(err, os.ErrExist):
	default:
		return fmt.Errorf("%w: %v", ErrPersist, err)
	}
	if created {
		if err := syncDirectory(s.root); err != nil {
			return fmt.Errorf("%w: %v", ErrPersist, err)
		}
	}
	f, err := os.CreateTemp(s.dir, ".state-*.tmp")
	if err != nil {
		return fmt.Errorf("%w: %v", ErrPersist, err)
	}
	name := f.Name()
	defer os.Remove(name)
	defer f.Close()
	if err := f.Chmod(stateFileMode); err != nil {
		return fmt.Errorf("%w: %v", ErrPersist, err)
	}
	if _, err := f.Write(raw); err != nil {
		return fmt.Errorf("%w: %v", ErrPersist, err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("%w: %v", ErrPersist, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("%w: %v", ErrPersist, err)
	}
	if err := os.Rename(name, filepath.Join(s.dir, stateFileName)); err != nil {
		return fmt.Errorf("%w: %v", ErrPersist, err)
	}
	if err := syncDirectory(s.dir); err != nil {
		return fmt.Errorf("%w: %v", ErrPersist, err)
	}
	return nil
}

func validateState(doc diskState) ([]Snapshot, error) {
	if doc.Version != stateVersion {
		return nil, fmt.Errorf("%w: unsupported state version", ErrCorrupt)
	}
	if len(doc.History) == 0 || len(doc.History) > maxHistory {
		return nil, fmt.Errorf("%w: policy history size", ErrCorrupt)
	}
	var previous uint64
	for i := range doc.History {
		snap := doc.History[i]
		if snap.Revision <= previous {
			return nil, fmt.Errorf("%w: policy revisions are not increasing", ErrCorrupt)
		}
		if snap.AppliedAt.IsZero() {
			return nil, fmt.Errorf("%w: policy applied time", ErrCorrupt)
		}
		if !validFingerprint(snap.Fingerprint) {
			return nil, fmt.Errorf("%w: policy fingerprint", ErrCorrupt)
		}
		if err := snap.Config.Validate(); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrCorrupt, err)
		}
		key, err := fingerprint(snap.Config)
		if err != nil || key != snap.Fingerprint {
			return nil, fmt.Errorf("%w: policy fingerprint mismatch", ErrCorrupt)
		}
		if snap.RestoredFrom >= snap.Revision && snap.RestoredFrom != 0 {
			return nil, fmt.Errorf("%w: restored policy revision", ErrCorrupt)
		}
		previous = snap.Revision
	}
	last := doc.History[len(doc.History)-1]
	if doc.Current.Revision != last.Revision || doc.Current.Fingerprint != last.Fingerprint ||
		doc.Current.RestoredFrom != last.RestoredFrom || !doc.Current.AppliedAt.Equal(last.AppliedAt) {
		return nil, fmt.Errorf("%w: current policy disagrees with history", ErrCorrupt)
	}
	return append([]Snapshot(nil), doc.History...), nil
}

func validFingerprint(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func syncDirectory(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
