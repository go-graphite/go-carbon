package alertstore

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"strings"
)

// Filesystem maps object keys directly to files under a Mimir bucket root.
type Filesystem struct {
	root     *os.Root
	writable bool
}

// OpenFilesystem opens an existing filesystem bucket. A writer needs
// case-sensitive filenames to represent all tenant keys without aliases.
func OpenFilesystem(dir string, writable bool) (*Filesystem, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	b := &Filesystem{root: root, writable: writable}
	if writable {
		if err := b.requireCaseSensitive(); err != nil {
			root.Close()
			return nil, err
		}
	}
	return b, nil
}

func (b *Filesystem) Close() error { return b.root.Close() }

const temporaryPrefix = "#alertstore-"

func (b *Filesystem) requireCaseSensitive() (err error) {
	name := temporaryPrefix + rand.Text()
	f, err := b.root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, b.root.Remove(name)) }()
	if err := f.Close(); err != nil {
		return err
	}
	_, err = b.root.Lstat(strings.ToUpper(name))
	switch {
	case err == nil:
		return errors.New("Alertmanager config requires a case-sensitive filesystem bucket")
	case errors.Is(err, fs.ErrNotExist):
		return nil
	default:
		return err
	}
}

func (b *Filesystem) Get(ctx context.Context, key string) ([]byte, error) {
	if err := checkKey(ctx, key); err != nil {
		return nil, err
	}
	if err := b.checkPath(ctx, key); err != nil {
		return nil, err
	}
	data, err := b.root.ReadFile(key)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrNotFound
	}
	return data, err
}

func (b *Filesystem) Put(ctx context.Context, key string, data []byte) error {
	if !b.writable {
		return errors.New("Alertmanager bucket is read-only")
	}
	if err := checkKey(ctx, key); err != nil {
		return err
	}
	dir := path.Dir(key)
	if dir != "." {
		// Check existing components before MkdirAll can follow a symlink.
		if err := b.checkPath(ctx, dir); err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		if err := b.root.MkdirAll(dir, 0750); err != nil {
			return err
		}
	}
	temporary := path.Join(dir, temporaryPrefix+rand.Text())
	f, err := b.root.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer b.root.Remove(temporary)
	_, writeErr := f.Write(data)
	if writeErr == nil {
		writeErr = f.Sync()
	}
	if err := errors.Join(writeErr, f.Close(), ctx.Err()); err != nil {
		return err
	}
	return b.root.Rename(temporary, key)
}

func (b *Filesystem) Delete(ctx context.Context, key string) error {
	if !b.writable {
		return errors.New("Alertmanager bucket is read-only")
	}
	if err := checkKey(ctx, key); err != nil {
		return err
	}
	if err := b.checkPath(ctx, key); err != nil {
		return err
	}
	info, err := b.root.Lstat(key)
	if errors.Is(err, fs.ErrNotExist) || (err == nil && info.IsDir()) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	err = b.root.Remove(key)
	if errors.Is(err, fs.ErrNotExist) {
		return ErrNotFound
	}
	return err
}

// checkPath rejects symlinks and special files. Read-only inspection also
// checks spelling so it can safely inspect a bucket copied to a case-folding
// filesystem, without creating any files to probe that volume.
func (b *Filesystem) checkPath(ctx context.Context, key string) error {
	dir := "."
	for component := range strings.SplitSeq(key, "/") {
		if err := ctx.Err(); err != nil {
			return err
		}
		current := path.Join(dir, component)
		info, err := b.root.Lstat(current)
		if errors.Is(err, fs.ErrNotExist) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if (current != key && !info.IsDir()) || (!info.IsDir() && !info.Mode().IsRegular()) {
			return fmt.Errorf("invalid Alertmanager bucket path %q", current)
		}
		if !b.writable {
			if err := b.checkSpelling(dir, component); err != nil {
				return err
			}
		}
		dir = current
	}
	return nil
}

func (b *Filesystem) checkSpelling(dir, component string) error {
	f, err := b.root.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	for {
		names, err := f.Readdirnames(128)
		for _, name := range names {
			if name == component {
				return nil
			}
		}
		if errors.Is(err, io.EOF) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
	}
}

func checkKey(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if key == "." || !fs.ValidPath(key) || strings.ContainsAny(key, "\\\x00") {
		return fmt.Errorf("invalid bucket key %q", key)
	}
	return nil
}
