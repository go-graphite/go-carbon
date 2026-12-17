package mimirblocks

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"time"

	"github.com/go-graphite/go-carbon/internal/s3store"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/fileutil"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

type S3Config struct {
	Client                   s3store.Config
	Bucket                   string
	Prefix                   string
	CacheDir                 string
	HeaderCacheBytes         int64
	PageCacheBytes           int64
	DiskPageCacheBytes       int64
	IndexSectionsCacheBytes  int64
	DisableMimirSparseHeader bool
	StartupTimeout           time.Duration
}

func (cfg S3Config) Validate() error {
	if cfg.Bucket == "" || cfg.Client.Region == "" {
		return errors.New("S3 bucket and region are required")
	}
	if _, err := objectName(cfg.Prefix); err != nil {
		return fmt.Errorf("S3 tenant prefix: %w", err)
	}
	if !filepath.IsAbs(cfg.CacheDir) {
		return errors.New("S3 cache-dir must be absolute")
	}
	if cfg.HeaderCacheBytes <= 0 || cfg.HeaderCacheBytes > 1<<30 {
		return errors.New("S3 header-cache-bytes must be between 1 byte and 1 GiB")
	}
	if cfg.PageCacheBytes < 0 || cfg.PageCacheBytes > 1<<30 {
		return errors.New("S3 page-cache-bytes must be between 0 and 1 GiB")
	}
	if cfg.DiskPageCacheBytes < 0 || cfg.DiskPageCacheBytes > 1<<40 {
		return errors.New("S3 disk-page-cache-bytes must be between 0 and 1 TiB")
	}
	if cfg.IndexSectionsCacheBytes < 0 || cfg.IndexSectionsCacheBytes > 1<<40 {
		return errors.New("S3 index-sections-cache-bytes must be between 0 and 1 TiB")
	}
	if cfg.StartupTimeout < 0 {
		return errors.New("S3 startup-timeout must be positive")
	}
	return nil
}

// OpenS3Blocks opens a startup snapshot. Each index ETag binds its cached
// header and subsequent range reads to the same immutable object.
func OpenS3Blocks(ctx context.Context, cfg S3Config) (blocks []*Block, err error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	timeout := cfg.StartupTimeout
	if timeout == 0 {
		timeout = 5 * time.Minute
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	bucket, err := NewS3Bucket(ctx, cfg.Client, cfg.Bucket, cfg.Prefix)
	if err != nil {
		return nil, err
	}
	files, err := inventory(ctx, bucket)
	if err != nil {
		return nil, err
	}
	return openS3Files(ctx, bucket, cfg, files, nil, nil, nil)
}

// A live source supplies its shared page cache and retained blocks. The
// startup snapshot supplies neither and keeps its existing cache ownership.
func openS3Files(ctx context.Context, bucket *S3Bucket, cfg S3Config, files []blockFiles, shared *pageCache, retained []*Block, discovery *blockDiscovery) (blocks []*Block, err error) {
	cache := headerCache{dir: filepath.Join(cfg.CacheDir, "mimirblocks-v1"), remaining: cfg.HeaderCacheBytes, disableMimirSparse: cfg.DisableMimirSparseHeader}
	if err := os.MkdirAll(cache.dir, 0700); err != nil {
		return nil, err
	}
	lock, _, err := fileutil.Flock(filepath.Join(cache.dir, "lock"))
	if err != nil {
		return nil, fmt.Errorf("lock sparse header cache: %w", err)
	}
	defer lock.Release()

	var sections *sectionsCache
	if cfg.IndexSectionsCacheBytes > 0 {
		sections = &sectionsCache{dir: cache.dir, remaining: cfg.IndexSectionsCacheBytes}
	}
	pages := shared
	if pages == nil {
		pages = newPageCache(cfg.PageCacheBytes)
	}
	ids := make([][sha256.Size]byte, len(files))
	indexes := make([]*remoteObject, len(files))
	keep := make(map[string]bool, len(files)+len(retained))
	for _, block := range retained {
		idx := block.index.(*sparseIndex)
		keep[cacheName(idx.object.id)] = true
		cache.remaining -= int64(len(idx.mappedHeader.file.Bytes()))
		if sections != nil && idx.sections != nil {
			keep[filepath.Base(sections.name(idx.object))] = true
			sections.remaining -= int64(len(idx.sections.file.Bytes()))
		}
	}
	active := 0
	for i, meta := range files {
		indexes[i], err = openRemoteObject(ctx, bucket, path.Join(meta.id, "index"), pages)
		if err != nil {
			if discovery.skip(meta.id, err) {
				continue
			}
			return nil, err
		}
		active++
		ids[i] = indexes[i].id
		keep[cacheName(ids[i])] = true
		if sections != nil {
			keep[filepath.Base(sections.name(indexes[i]))] = true
		}
	}
	if err := cache.prune(keep); err != nil {
		return nil, err
	}

	opened := make([]*Block, len(files))
	defer func() {
		if err != nil {
			err = errors.Join(err, closeBlocks(opened))
		}
	}()
	switch {
	case shared != nil && pages.disk != nil:
		pages.disk.refs.Add(int64(active))
	case shared == nil && cfg.DiskPageCacheBytes > 0 && active > 0:
		if err := attachDiskPages(pages, cfg, active); err != nil {
			return nil, err
		}
	}
	for i, meta := range files {
		if indexes[i] != nil {
			opened[i] = &Block{id: meta.id, min: meta.min, max: meta.max, diskPages: pages.disk,
				remoteSegments: make([]*remoteObject, 0, len(meta.segments))}
		}
	}
	for i, b := range opened {
		if b == nil {
			continue
		}
		name := filepath.Join(cache.dir, cacheName(ids[i]))
		h, err := cache.load(name, indexes[i].size, ids[i])
		switch {
		case err == nil:
			idx := &sparseIndex{object: indexes[i], mappedHeader: h}
			if sections != nil {
				idx.sections = sections.open(ctx, idx)
			}
			b.index = idx
		case errors.Is(err, errSparseHeader):
			if err := os.Remove(name); err != nil {
				return nil, err
			}
		case !errors.Is(err, os.ErrNotExist):
			return nil, err
		}
	}
	pruneMissing := false
	for i, meta := range files {
		b := opened[i]
		if b == nil {
			continue
		}
		err := finishS3Block(ctx, b, meta, indexes[i], &cache, sections, cfg.HeaderCacheBytes, discovery != nil)
		if err == nil {
			continue
		}
		var missing *missingBlockObject
		if !errors.As(err, &missing) || !discovery.skip(meta.id, err) {
			return nil, fmt.Errorf("block %s: %w", meta.id, err)
		}
		if idx, ok := b.index.(*sparseIndex); ok {
			cache.remaining += int64(len(idx.mappedHeader.file.Bytes()))
			if idx.sections != nil {
				sections.remaining += int64(len(idx.sections.file.Bytes()))
			}
		}
		if err := b.Close(); err != nil {
			return nil, err
		}
		opened[i] = nil
		delete(keep, cacheName(ids[i]))
		if sections != nil {
			delete(keep, filepath.Base(sections.name(indexes[i])))
		}
		pruneMissing = true
	}
	if pruneMissing {
		if err := cache.prune(keep); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return opened, nil
}

func finishS3Block(ctx context.Context, b *Block, meta blockFiles, object *remoteObject, cache *headerCache, sections *sectionsCache, headerBudget int64, live bool) error {
	if b.index == nil {
		h, err := cache.build(ctx, object, object.id, sections, meta.mimirSparseSize)
		if err != nil {
			return err
		}
		idx := &sparseIndex{object: object, mappedHeader: h}
		if sections != nil {
			idx.sections = sections.open(ctx, idx)
		}
		b.index = idx
	} else if sections != nil {
		idx := b.index.(*sparseIndex)
		if idx.sections == nil && sections.fits(idx.mappedHeader) {
			// A sparse header already verified for this ETag remains
			// usable if the optional rebuild cannot complete.
			if _, err := buildSparseHeader(ctx, object, headerBudget, sections); err == nil {
				idx.sections = sections.open(ctx, idx)
			} else if live {
				var missing *missingBlockObject
				if errors.As(err, &missing) {
					return err
				}
			}
		}
	}
	for _, name := range meta.segments {
		obj, err := openRemoteObject(ctx, object.bucket, path.Join(meta.id, "chunks", name), object.pages)
		if err != nil {
			return err
		}
		header, err := obj.get(ctx, 0, chunks.SegmentHeaderSize)
		if err != nil {
			return err
		}
		if !validSegmentHeader(header) {
			return fmt.Errorf("invalid TSDB chunk segment %q", obj.key)
		}
		b.remoteSegments = append(b.remoteSegments, obj)
	}
	stones, err := readTombstones(ctx, object.bucket, path.Join(meta.id, tombstones.TombstonesFilename))
	if err != nil {
		return err
	}
	b.stones = stones
	return nil
}

func attachDiskPages(pages *pageCache, cfg S3Config, refs int) error {
	disk, err := openDiskPages(cfg.CacheDir, cfg.DiskPageCacheBytes, refs)
	if err != nil {
		return err
	}
	pages.disk = disk
	pages.symbols = newSymbolCache(pages.limit / 16)
	if pages.symbols != nil {
		pages.limit -= pages.symbols.cost()
	}
	return nil
}

func openRemoteObject(ctx context.Context, bucket *S3Bucket, key string, pages *pageCache) (*remoteObject, error) {
	info, err := bucket.head(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", key, err)
	}
	if info.etag == "" {
		return nil, fmt.Errorf("%s: missing S3 ETag", key)
	}
	id := sha256.Sum256(fmt.Appendf(nil, "%s\x00%s\x00%d\x00%s", bucket.namespace, key, info.size, info.etag))
	return &remoteObject{bucket: bucket, key: key, objectInfo: info, id: id, pages: pages}, nil
}

func (b *Block) remoteChunk(ctx context.Context, segment uint64, offset int64, ref chunks.ChunkRef) (chunkenc.Chunk, error) {
	if segment >= uint64(len(b.remoteSegments)) {
		return nil, fmt.Errorf("TSDB chunk reference %d is out of bounds", ref)
	}
	obj := b.remoteSegments[segment]
	if offset < chunks.SegmentHeaderSize || offset >= obj.size {
		return nil, fmt.Errorf("TSDB chunk reference %d is out of bounds", ref)
	}
	prefix, err := obj.read(ctx, offset, min(binary.MaxVarintLen64, obj.size-offset))
	if err != nil {
		return nil, err
	}
	n, k := binary.Uvarint(prefix)
	left := obj.size - offset - int64(k) - chunkOverhead
	if k <= 0 || left < 0 || n > uint64(left) || n > maxObjectRead-binary.MaxVarintLen64-chunkOverhead {
		return nil, fmt.Errorf("TSDB chunk reference %d has invalid length", ref)
	}
	data, err := obj.read(ctx, offset, int64(k)+int64(n)+chunkOverhead)
	if err != nil {
		return nil, err
	}
	return decodeChunk(data, ref)
}
