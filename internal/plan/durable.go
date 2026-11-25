package plan

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// ensureDirectory persists directory entries created below an existing root.
// Existing entries are validated without following symbolic links.
func ensureDirectory(parent string, components ...string) (string, error) {
	current := parent
	if err := verifyDirectory(current); err != nil {
		return "", err
	}
	for _, component := range components {
		next := filepath.Join(current, component)
		err := os.Mkdir(next, 0700)
		switch {
		case err == nil:
			if err := syncDir(current); err != nil {
				return "", fmt.Errorf("persist directory %s: %w", next, err)
			}
		case errors.Is(err, fs.ErrExist):
			if err := verifyDirectory(next); err != nil {
				return "", err
			}
		default:
			return "", err
		}
		current = next
	}
	// Sync both paths if another writer created the directories concurrently.
	if dir := filepath.Dir(current); dir != parent {
		if err := syncDir(dir); err != nil {
			return "", err
		}
	}
	if current != parent {
		if err := syncDir(parent); err != nil {
			return "", err
		}
	}
	return current, nil
}

func verifyDirectory(path string) error {
	fi, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !fi.IsDir() {
		return fmt.Errorf("%w: %s must be a directory", ErrCorrupt, path)
	}
	return nil
}
