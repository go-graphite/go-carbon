package rulestore

import (
	"context"
	"crypto/rand"
	"errors"
	"io/fs"
	"os"
	"path"
	"strings"
)

// Filesystem is a Mimir filesystem backend rooted at the ruler_storage
// directory. Use a case-sensitive filesystem to preserve the object keyspace.
type Filesystem struct {
	root *os.Root
}

func OpenFilesystem(dir string) (*Filesystem, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return &Filesystem{root: root}, nil
}

func (b *Filesystem) Close() error { return b.root.Close() }

func (b *Filesystem) List(ctx context.Context, prefix string) ([]string, error) {
	dir := strings.TrimSuffix(prefix, "/")
	if dir == "" {
		dir = "."
	}
	var keys []string
	err := fs.WalkDir(b.root.FS(), dir, func(key string, entry fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if entry.Type().IsRegular() && !strings.HasPrefix(entry.Name(), ".rulestore-") {
			keys = append(keys, key)
		}
		return nil
	})
	return keys, err
}

func (b *Filesystem) Get(ctx context.Context, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return b.root.ReadFile(key)
}

func (b *Filesystem) Put(ctx context.Context, key string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dir := path.Dir(key)
	if err := b.root.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	// Publish only complete objects. Staging beside the final key makes the
	// rename atomic and prevents concurrent writers touching the same file.
	tmp := path.Join(dir, ".rulestore-"+rand.Text())
	f, err := b.root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
	if err != nil {
		return err
	}
	defer b.root.Remove(tmp)
	_, writeErr := f.Write(data)
	if writeErr == nil {
		writeErr = f.Sync()
	}
	if err := errors.Join(writeErr, f.Close(), ctx.Err()); err != nil {
		return err
	}
	return b.root.Rename(tmp, key)
}

func (b *Filesystem) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	err := b.root.Remove(key)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}
