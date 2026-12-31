// Package v2root coordinates exclusive access to a v2 store root.
package v2root

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// NativeCatalogDir is the committed catalog directory of a bootstrapped archive.
const NativeCatalogDir = "owner-000"

// Acquire takes the daemon's nonblocking root lock. Keep the returned file
// open for the entire operation and leave the lock file in place on close.
func Acquire(root string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(root, "restart.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	return lock(f)
}

// AcquireExisting locks a committed root without creating any files. Allow
// the directory inode as a fallback only for legacy offline readers.
func AcquireExisting(root *os.Root, legacy bool) (*os.File, error) {
	const name = "restart.lock"
	st, err := root.Lstat(name)
	if legacy && errors.Is(err, os.ErrNotExist) {
		f, err := root.Open(".")
		if err != nil {
			return nil, err
		}
		return lock(f)
	}
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, errors.New("owner file is not regular: " + name)
	}
	f, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	return lock(f)
}

func lock(f *os.File) (*os.File, error) {
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

// Release unlocks and closes a root lock. A child between fork and exec can
// still hold a reference to the open file description, even with close-on-exec
// set, so closing the owner's descriptor alone may leave the lock held.
func Release(f *os.File) error {
	return errors.Join(syscall.Flock(int(f.Fd()), syscall.LOCK_UN), f.Close())
}

// AcquireForImport also excludes roots reserved for a writable store or a
// committed native archive.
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
	if _, err := os.Lstat(filepath.Join(root, NativeCatalogDir)); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			err = errors.New("cannot import into a native archive root")
		}
		return nil, errors.Join(err, lock.Close())
	}
	return lock, nil
}
