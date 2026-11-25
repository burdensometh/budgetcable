//go:build linux

package plan

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

func LockDirectory(root string) (func(), error) {
	f, err := os.OpenFile(filepath.Join(root, ".writer"), os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("artifact store already locked or unavailable: %w", err)
	}
	return func() { _ = f.Close() }, nil
}
