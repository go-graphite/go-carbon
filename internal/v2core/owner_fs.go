package v2core

import (
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/cockroachdb/pebble/vfs"
	"golang.org/x/sys/unix"
)

// Pebble normally creates or truncates LOCK even for a read-only database.
// Use a shared POSIX record lock on the existing file so a catalog can be read
// from a read-only filesystem and stays mutually exclusive with a writer.
type readOnlyCatalogFS struct{ vfs.FS }

func (readOnlyCatalogFS) Lock(name string) (io.Closer, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	lock := unix.Flock_t{Type: unix.F_RDLCK, Whence: io.SeekStart}
	if err := unix.FcntlFlock(f.Fd(), unix.F_SETLK, &lock); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

// Lock the same inode as the bootstrap writer without creating or changing
// it. Older offline cores lack a root lock. For those, use the directory inode
// to serialize offline opens and the catalog LOCK to exclude a Pebble writer.
func lockReadOnly(root *os.Root) (*os.File, error) {
	f, err := openRegular(root, "restart.lock")
	if errors.Is(err, os.ErrNotExist) {
		f, err = root.Open(".")
	}
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

func openRegular(root *os.Root, name string) (*os.File, error) {
	st, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, errors.New("owner file is not regular: " + name)
	}
	return root.Open(name)
}

func syncDirectory(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// Resolve the existing parent once before creating a destination entry.
func ownerDestination(path string) (string, error) {
	if path == "" {
		return "", errors.New("native root required")
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return "", err
	}
	return filepath.Join(parent, filepath.Base(path)), nil
}

func containsPath(dir, path string) bool {
	rel, err := filepath.Rel(dir, path)
	return err == nil && filepath.IsLocal(rel)
}
