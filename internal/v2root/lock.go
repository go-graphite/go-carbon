// Package v2root coordinates exclusive access to a v2 store root.
package v2root

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// Acquire takes the daemon's nonblocking root lock. Keep the returned file
// open for the entire operation and leave the lock file in place on close.
func Acquire(root string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(root, "restart.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

// AcquireForImport also checks for restart geometry left by a writable store.
func AcquireForImport(root string) (*os.File, error) {
	if root == "" {
		return nil, errors.New("missing import store root")
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	lock, err := Acquire(root)
	if err != nil {
		return nil, fmt.Errorf("lock v2 root: %w", err)
	}
	if _, err := os.Stat(filepath.Join(root, "restart.json")); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			err = errors.New("cannot import into a writable v2 store")
		}
		return nil, errors.Join(err, lock.Close())
	}
	return lock, nil
}
