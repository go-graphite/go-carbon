package mimirblocks

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lomik/zapwriter"
	"github.com/oklog/ulid/v2"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

const (
	bucketIndexKey              = "bucket-index.json.gz"
	tenantMarkKey               = "markers/tenant-deletion-mark.json"
	maxIndexBytes               = 64 << 20
	defaultMetaFetchConcurrency = 32
)

// SyncConfig changes history discovery only when SyncInterval is positive.
type SyncConfig struct {
	SyncInterval         time.Duration
	DeletionDelay        time.Duration
	MaxIndexAge          time.Duration
	ScanIfIndexMissing   bool
	MetaFetchConcurrency int // Zero uses the default.
}

func (cfg SyncConfig) Validate() error {
	if cfg.SyncInterval < 0 || cfg.DeletionDelay < 0 || cfg.MaxIndexAge < 0 {
		return errors.New("history sync-interval, deletion-delay and max-index-age must be nonnegative")
	}
	if cfg.MetaFetchConcurrency < 0 {
		return errors.New("history meta-fetch-concurrency must be nonnegative")
	}
	return nil
}

type indexedBlock struct {
	ID             string `json:"block_id"`
	Min            *int64 `json:"min_time"`
	Max            *int64 `json:"max_time"`
	SegmentsFormat string `json:"segments_format"`
	SegmentsNum    int    `json:"segments_num"`
}

type indexedDeletion struct {
	ID   string `json:"block_id"`
	Time int64  `json:"deletion_time"`
}

type bucketIndex struct {
	Version   int               `json:"version"`
	UpdatedAt int64             `json:"updated_at"`
	Blocks    []indexedBlock    `json:"blocks"`
	Marks     []indexedDeletion `json:"block_deletion_marks"`
}

func decodeBucketIndex(data []byte) (bucketIndex, error) {
	var idx bucketIndex
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return idx, err
	}
	defer gz.Close()
	raw, err := io.ReadAll(io.LimitReader(gz, maxIndexBytes+1))
	if err != nil {
		return idx, err
	}
	if len(raw) > maxIndexBytes {
		return idx, errors.New("bucket index exceeds metadata budget")
	}
	if err := json.Unmarshal(raw, &idx); err != nil {
		return idx, err
	}
	if idx.Version != 1 && idx.Version != 2 {
		return idx, fmt.Errorf("unsupported bucket index version %d", idx.Version)
	}
	return idx, nil
}

type blockInventory struct {
	files     []blockFiles
	expires   map[string]time.Time
	updatedAt time.Time
	scanned   bool
}

func discoverBlocks(ctx context.Context, bucket Bucket, cfg SyncConfig, now time.Time, discovery *blockDiscovery) (blockInventory, error) {
	data, err := bucket.Get(ctx, bucketIndexKey, 0, -1)
	if errors.Is(err, fs.ErrNotExist) {
		if !cfg.ScanIfIndexMissing {
			return blockInventory{}, nil
		}
		// The querier reads a published index even while tenant deletion
		// is pending. A fallback scan must not resurrect the deleted tenant.
		if _, err := bucket.Size(ctx, tenantMarkKey); !errors.Is(err, fs.ErrNotExist) {
			return blockInventory{}, err
		}
		return discoverScannedBlocks(ctx, bucket, cfg, now, discovery)
	}
	if err != nil {
		return blockInventory{}, err
	}
	idx, err := decodeBucketIndex(data)
	if err != nil {
		return blockInventory{}, &CorruptBucketIndexError{cause: err}
	}
	updated := time.Unix(idx.UpdatedAt, 0)
	if err := checkIndexAge(now, updated, cfg.MaxIndexAge); err != nil {
		return blockInventory{}, err
	}

	out := blockInventory{updatedAt: updated, expires: make(map[string]time.Time, len(idx.Marks))}
	for _, mark := range idx.Marks {
		if _, err := ulid.ParseStrict(mark.ID); err != nil || mark.Time <= 0 {
			return blockInventory{}, fmt.Errorf("invalid deletion mark for block %q", mark.ID)
		}
		rememberDeletion(out.expires, mark.ID, time.Unix(mark.Time, 0).Add(cfg.DeletionDelay))
	}
	seen := make(map[string]bool, len(idx.Blocks))
	for _, block := range idx.Blocks {
		if _, err := ulid.ParseStrict(block.ID); err != nil || seen[block.ID] ||
			block.Min == nil || block.Max == nil || *block.Min >= *block.Max {
			return blockInventory{}, fmt.Errorf("invalid or duplicate block %q in bucket index", block.ID)
		}
		seen[block.ID] = true
		if expiredDeletion(out.expires[block.ID], now) {
			continue
		}
		files := blockFiles{id: block.ID, min: *block.Min, max: *block.Max}
		if block.SegmentsFormat == "1b6d" {
			if block.SegmentsNum < 0 || block.SegmentsNum > 999999 {
				return blockInventory{}, fmt.Errorf("invalid segment count for block %q", block.ID)
			}
			// Count is materialized only for a block being opened.
			files.segmentCount = block.SegmentsNum
		}
		out.files = append(out.files, files)
	}
	sortBlocks(out.files)
	return out, ctx.Err()
}

func rememberDeletion(marks map[string]time.Time, id string, deadline time.Time) {
	if earlier := marks[id]; earlier.IsZero() || deadline.Before(earlier) {
		marks[id] = deadline
	}
}

func expiredDeletion(deadline, now time.Time) bool {
	return !deadline.IsZero() && now.After(deadline)
}

func discoverScannedBlocks(ctx context.Context, bucket Bucket, cfg SyncConfig, now time.Time, discovery *blockDiscovery) (blockInventory, error) {
	keys, err := bucket.List(ctx, "")
	if err != nil {
		return blockInventory{}, err
	}
	out := blockInventory{updatedAt: now, scanned: true, expires: make(map[string]time.Time)}
	dropped := make(map[string]bool)
	for _, key := range keys {
		dir, name := path.Split(key)
		var id string
		switch {
		case dir == "markers/":
			id, _ = strings.CutSuffix(name, "-deletion-mark.json")
		case name == "deletion-mark.json":
			id = strings.TrimSuffix(dir, "/")
		}
		if _, err := ulid.ParseStrict(id); err != nil {
			continue
		}
		raw, err := bucket.Get(ctx, key, 0, -1)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return blockInventory{}, err
		}
		var mark struct {
			ID      string `json:"id"`
			Version int    `json:"version"`
			Time    int64  `json:"deletion_time"`
		}
		if err := json.Unmarshal(raw, &mark); err != nil {
			return blockInventory{}, fmt.Errorf("%s: %w", key, err)
		}
		if mark.ID != id || mark.Version != 1 || mark.Time <= 0 {
			return blockInventory{}, fmt.Errorf("%s: invalid deletion mark", key)
		}
		rememberDeletion(out.expires, id, time.Unix(mark.Time, 0).Add(cfg.DeletionDelay))
		dropped[id] = expiredDeletion(out.expires[id], now)
	}
	out.files, err = scanInventory(ctx, bucket, keys, dropped, cfg.MetaFetchConcurrency, discovery)
	return out, err
}

func indexedSegments(ctx context.Context, bucket Bucket, files *blockFiles, discovery *blockDiscovery) error {
	meta, raw, err := readBlockMeta(ctx, bucket, files.id, discovery)
	if err != nil {
		return err
	}
	if *meta.MinTime != files.min || *meta.MaxTime != files.max {
		return fmt.Errorf("block %s: bucket index and meta.json time ranges differ", files.id)
	}
	files.mimirSparseSize = listedMimirSparseSize(raw)
	if files.segmentCount > 0 {
		files.segments = make([]string, files.segmentCount)
		for i := range files.segments {
			files.segments[i] = fmt.Sprintf("%06d", i+1)
		}
		return nil
	}
	var extra struct {
		Thanos struct {
			SegmentFiles []string `json:"segment_files"`
			Files        []struct {
				Path string `json:"rel_path"`
			} `json:"files"`
		} `json:"thanos"`
	}
	if err := json.Unmarshal(raw, &extra); err != nil {
		return fmt.Errorf("block %s: invalid Thanos metadata: %w", files.id, err)
	}
	files.segments = extra.Thanos.SegmentFiles
	if len(files.segments) == 0 {
		for _, file := range extra.Thanos.Files {
			if name, ok := strings.CutPrefix(file.Path, "chunks/"); ok && isChunkSegment(name) {
				files.segments = append(files.segments, name)
			}
		}
	}
	if len(files.segments) == 0 {
		prefix := files.id + "/chunks/"
		keys, err := bucket.List(ctx, prefix)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		for _, key := range keys {
			if name, ok := strings.CutPrefix(key, prefix); ok && isChunkSegment(name) {
				files.segments = append(files.segments, name)
			}
		}
	}
	return sortSegments(files)
}

// DiscoveryCounts includes attempts in failed refreshes since the source opened.
type DiscoveryCounts struct {
	MetaGets             uint64
	MissingBlocks        uint64
	MimirSparseHits      uint64
	MimirSparseFallbacks uint64
}

type blockDiscovery struct {
	metaGets      atomic.Uint64
	missingBlocks atomic.Uint64
}

func (d *blockDiscovery) skip(id string, err error) bool {
	if d == nil || !errors.Is(err, fs.ErrNotExist) {
		return false
	}
	d.missingBlocks.Add(1)
	zapwriter.Logger("mimirblocks").Warn("History block disappeared during discovery", zap.String("block", id), zap.Error(err))
	return true
}

// fetchBlockMetadata keeps result slots in inventory order regardless of
// request completion order. Cancel outstanding reads on any fatal error.
func fetchBlockMetadata(ctx context.Context, files []blockFiles, concurrency int, discovery *blockDiscovery, fetch func(context.Context, *blockFiles) error) ([]blockFiles, error) {
	if len(files) == 0 {
		return files, ctx.Err()
	}
	load := func(ctx context.Context, file *blockFiles) error {
		if err := fetch(ctx, file); err != nil {
			if !discovery.skip(file.id, err) {
				return err
			}
			*file = blockFiles{}
		}
		return nil
	}
	if concurrency == 1 || len(files) == 1 {
		for i := range files {
			if err := load(ctx, &files[i]); err != nil {
				return nil, err
			}
		}
	} else {
		g, workerCtx := errgroup.WithContext(ctx)
		var next atomic.Int64
		for range min(concurrency, len(files)) {
			g.Go(func() error {
				for workerCtx.Err() == nil {
					i := int(next.Add(1) - 1)
					if i >= len(files) {
						break
					}
					if err := load(workerCtx, &files[i]); err != nil {
						return err
					}
				}
				return nil
			})
		}
		if err := g.Wait(); err != nil {
			return nil, err
		}
	}
	return slices.DeleteFunc(files, func(f blockFiles) bool { return f.id == "" }), ctx.Err()
}

// DiscoveryError carries a bucket-index diagnostic safe to return to a query client.
type DiscoveryError interface {
	error
	bucketDiscoveryError()
}

// CorruptBucketIndexError retains the decoder failure for operators.
type CorruptBucketIndexError struct {
	cause error
}

func (e *CorruptBucketIndexError) Error() string         { return "bucket index corrupted" }
func (e *CorruptBucketIndexError) Unwrap() error         { return e.cause }
func (e *CorruptBucketIndexError) bucketDiscoveryError() {}

// StaleBucketIndexError is returned before answering from an outdated index.
type StaleBucketIndexError struct {
	UpdatedAt time.Time
	MaxAge    time.Duration
}

func (e *StaleBucketIndexError) Error() string {
	return fmt.Sprintf("the bucket index is too old. It was last updated at %s, which exceeds the maximum allowed staleness period of %v (err-mimir-bucket-index-too-old)",
		e.UpdatedAt.UTC().Format(time.RFC3339Nano), e.MaxAge)
}

func (e *StaleBucketIndexError) bucketDiscoveryError() {}

func checkIndexAge(now, updatedAt time.Time, maxAge time.Duration) error {
	if !updatedAt.IsZero() && now.Sub(updatedAt) > maxAge {
		return &StaleBucketIndexError{UpdatedAt: updatedAt, MaxAge: maxAge}
	}
	return nil
}
