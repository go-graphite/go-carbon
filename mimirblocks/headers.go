package mimirblocks

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/prometheus/prometheus/tsdb/fileutil"
)

type headerCache struct {
	dir                string
	remaining          int64
	disableMimirSparse bool
}

func cacheName(id [sha256.Size]byte) string { return fmt.Sprintf("%x.header", id) }

func (c *headerCache) prune(keep map[string]bool) error {
	entries, err := os.ReadDir(c.dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		// The directory is dedicated to headers. Preserve the lock and
		// ignore entries that are outside our format.
		if !keep[name] && (strings.HasSuffix(name, ".header") || strings.HasSuffix(name, sectionsExt) || strings.HasPrefix(name, ".header-tmp-")) {
			if err := os.Remove(filepath.Join(c.dir, name)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *headerCache) build(ctx context.Context, object *remoteObject, id [sha256.Size]byte, sections *sectionsCache, mimirSize int64) (*mappedHeader, error) {
	name := filepath.Join(c.dir, cacheName(id))
	var built *sparseHeader
	// A cold dense cache needs the actual section records. The existing
	// scan produces both files in that case.
	if !c.disableMimirSparse && sections == nil && mimirSize > 0 {
		built = tryMimirSparseHeader(ctx, object, mimirSize, c.remaining)
	}
	if built == nil {
		var err error
		built, err = buildSparseHeader(ctx, object, c.remaining, sections)
		if err != nil {
			return nil, err
		}
	}
	body := built.encode()
	if int64(len(body))+sha256.Size > c.remaining {
		return nil, errors.New("sparse header disk budget exceeded")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := writeHeader(name, body, headerDigest(id, body)); err != nil {
		return nil, err
	}
	return c.load(name, object.size, id)
}

func (c *headerCache) load(name string, objectSize int64, id [sha256.Size]byte) (*mappedHeader, error) {
	info, err := os.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() < sha256.Size+headerFixed {
		return nil, errSparseHeader
	}
	if info.Size() > c.remaining {
		// Rebuild within the current budget. This also handles a damaged
		// cache entry with an unexpectedly large length.
		return nil, errSparseHeader
	}
	file, err := fileutil.OpenMmapFile(name)
	if err != nil {
		return nil, err
	}
	data := file.Bytes()
	if int64(len(data)) != info.Size() || !bytes.Equal(data[:sha256.Size], headerDigest(id, data[sha256.Size:])) {
		return nil, errors.Join(errSparseHeader, file.Close())
	}
	h, err := decodeMappedHeader(data[sha256.Size:], objectSize)
	if err != nil {
		return nil, errors.Join(err, file.Close())
	}
	h.file = file
	c.remaining -= int64(len(data))
	return h, nil
}

func writeHeader(name string, body, checksum []byte) error {
	f, err := os.CreateTemp(filepath.Dir(name), ".header-tmp-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, sumErr := f.Write(checksum)
	_, bodyErr := f.Write(body)
	if err := errors.Join(sumErr, bodyErr, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), name)
}
