// Package mimirblocks opens immutable Prometheus TSDB blocks in a read-only bucket.
package mimirblocks

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"

	"github.com/blevesearch/mmap-go"
)

// Bucket addresses immutable objects by slash-separated keys. A negative length
// reads a small object through EOF. List takes a directory prefix (or "").
type Bucket interface {
	Get(ctx context.Context, key string, offset, length int64) ([]byte, error)
	Size(ctx context.Context, key string) (int64, error)
	List(ctx context.Context, prefix string) ([]string, error)
}

// FileBucket confines object access to a local directory, including symlinks.
type FileBucket struct {
	root *os.Root
}

func OpenFileBucket(dir string) (*FileBucket, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	return &FileBucket{root: root}, nil
}

func (b *FileBucket) Close() error { return b.root.Close() }

func objectName(key string) (string, error) {
	if key == "." || !fs.ValidPath(key) || strings.ContainsAny(key, "\\:\x00") {
		return "", fmt.Errorf("invalid object key %q", key)
	}
	return filepath.Localize(key)
}

func (b *FileBucket) open(ctx context.Context, key string) (*os.File, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	name, err := objectName(key)
	if err != nil {
		return nil, 0, err
	}
	info, err := b.root.Stat(name)
	if err != nil {
		return nil, 0, err
	}
	if !info.Mode().IsRegular() {
		return nil, 0, fmt.Errorf("object %q is not a regular file", key)
	}
	f, err := b.root.Open(name)
	return f, info.Size(), err
}

func (b *FileBucket) Get(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if offset < 0 {
		return nil, errors.New("negative object offset")
	}
	f, size, err := b.open(ctx, key)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	remaining := max(0, size-offset)
	if length < 0 {
		if remaining > 64<<20 {
			return nil, errors.New("whole-object read exceeds metadata budget")
		}
		length = remaining
	}
	length = min(length, remaining)
	if length > math.MaxInt {
		return nil, errors.New("object range exceeds addressable size")
	}
	if length == 0 {
		return nil, ctx.Err()
	}
	data := make([]byte, int(length))
	n, err := f.ReadAt(data, offset)
	return data[:n], errors.Join(err, ctx.Err())
}

func (b *FileBucket) Size(ctx context.Context, key string) (int64, error) {
	f, size, err := b.open(ctx, key)
	if err != nil {
		return 0, err
	}
	return size, f.Close()
}

func (b *FileBucket) List(ctx context.Context, prefix string) ([]string, error) {
	dir := "."
	if prefix != "" {
		var err error
		dir, err = objectName(strings.TrimSuffix(prefix, "/"))
		if err != nil {
			return nil, err
		}
	}
	var keys []string
	err := fs.WalkDir(b.root.FS(), filepath.ToSlash(dir), func(key string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !d.IsDir() {
			keys = append(keys, key)
		}
		return nil
	})
	return keys, err
}

// mapObject leaves index and chunk pages in the OS page cache. The caller
// owns the mapping. Metadata reads and enumeration still use Bucket.
func (b *FileBucket) mapObject(ctx context.Context, key string) (mmap.MMap, error) {
	f, size, err := b.open(ctx, key)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if size <= 0 || size > math.MaxInt {
		return nil, fmt.Errorf("object %q has unsupported size %d", key, size)
	}
	return mmap.MapRegion(f, int(size), mmap.RDONLY, 0, 0)
}
