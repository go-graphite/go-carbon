package mimirblocks

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"time"
)

// BlockSource refreshes one tenant. Its caller serializes Sync and Close
// and keeps the blocks of previous alive until Sync returns.
type BlockSource struct {
	bucket  Bucket
	file    *FileBucket
	lazy    *lazyBlocks
	lookups *indexLookups

	discovery    blockDiscovery
	cfg          SyncConfig
	cutover      *int64
	lookupBudget int64
}

// BlockSnapshot describes an immutable set of open blocks. The caller owns
// their lifetimes, including blocks carried forward from the previous set.
type BlockSnapshot struct {
	Blocks []*Block

	byID        map[string]*Block
	deletions   map[*Block]time.Time
	nextExpiry  time.Time
	indexTime   time.Time
	scanTime    time.Time
	maxIndexAge time.Duration
	version     [sha256.Size]byte
}

func OpenBlockSource(ctx context.Context, dir string, s3cfg *S3Config, cfg SyncConfig, cutover *int64, lookupBudget int64) (*BlockSource, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.SyncInterval == 0 {
		return nil, errors.New("live block source requires a positive sync-interval")
	}
	if err := ValidateLookupCacheBytes(lookupBudget); err != nil {
		return nil, err
	}
	if cfg.MaxIndexAge == 0 {
		cfg.MaxIndexAge = time.Hour
	}
	if cfg.MetaFetchConcurrency == 0 {
		cfg.MetaFetchConcurrency = defaultMetaFetchConcurrency
	}
	src := &BlockSource{cfg: cfg, lookupBudget: lookupBudget}
	if cutover != nil {
		value := *cutover
		src.cutover = &value
	}
	if s3cfg != nil {
		if err := s3cfg.Validate(); err != nil {
			return nil, err
		}
		bucket, err := NewS3Bucket(ctx, s3cfg.Client, s3cfg.Bucket, s3cfg.Prefix)
		if err != nil {
			return nil, err
		}
		src.lazy, err = newLazyBlocks(bucket, *s3cfg, lookupBudget, &src.discovery)
		if err != nil {
			return nil, err
		}
		src.bucket = bucket
	} else {
		bucket, err := OpenFileBucket(dir)
		if err != nil {
			return nil, err
		}
		src.bucket, src.file = bucket, bucket
	}
	return src, nil
}

func (s *BlockSource) DiscoveryCounts() DiscoveryCounts {
	counts := DiscoveryCounts{MetaGets: s.discovery.metaGets.Load(), MissingBlocks: s.discovery.missingBlocks.Load()}
	if s.lazy != nil {
		counts.MimirSparseHits = s.lazy.bucket.mimirSparseHits.Load()
		counts.MimirSparseFallbacks = s.lazy.bucket.mimirSparseFallbacks.Load()
	}
	return counts
}

func (s *BlockSource) Sync(ctx context.Context, previous *BlockSnapshot, now time.Time) (*BlockSnapshot, error) {
	inventory, err := discoverBlocks(ctx, s.bucket, s.cfg, now, &s.discovery)
	if err != nil {
		return nil, err
	}
	next := &BlockSnapshot{
		byID:        make(map[string]*Block, len(inventory.files)),
		deletions:   make(map[*Block]time.Time),
		maxIndexAge: s.cfg.MaxIndexAge,
	}
	if inventory.scanned {
		next.scanTime = inventory.updatedAt
	} else {
		next.indexTime = inventory.updatedAt
	}
	var additions []blockFiles
	for _, files := range inventory.files {
		if s.cutover != nil && files.min >= *s.cutover {
			continue
		}
		if previous != nil {
			if old := previous.byID[files.id]; old != nil && (old.lazy == nil || !old.lazy.missing.Load()) {
				if old.min != files.min || old.max != files.max {
					return nil, fmt.Errorf("block %s: immutable time range changed", files.id)
				}
				next.byID[files.id] = old
				continue
			}
		}
		additions = append(additions, files)
	}
	if !inventory.scanned {
		additions, err = fetchBlockMetadata(ctx, additions, s.cfg.MetaFetchConcurrency, &s.discovery, func(ctx context.Context, files *blockFiles) error {
			return indexedSegments(ctx, s.bucket, files, &s.discovery)
		})
		if err != nil {
			return nil, err
		}
	}
	if s.lazy != nil {
		for _, files := range additions {
			next.byID[files.id] = &Block{id: files.id, min: files.min, max: files.max, lazy: &lazyBlock{source: s.lazy, files: files}}
		}
	} else if len(additions) != 0 {
		opened, err := openFileBlocks(ctx, s.file, additions, &s.discovery)
		if err != nil {
			return nil, err
		}
		for i, block := range opened {
			if block == nil {
				continue
			}
			if s.lookups == nil && s.lookupBudget > 0 {
				CacheIndexLookups(opened[i:i+1], s.lookupBudget)
				s.lookups = block.lookups
			}
			block.lookups = s.lookups
			next.byID[additions[i].id] = block
		}
	}
	next.Blocks = make([]*Block, 0, len(next.byID))
	for _, files := range inventory.files {
		block := next.byID[files.id]
		if block == nil {
			continue
		}
		next.Blocks = append(next.Blocks, block)
		if expiry := inventory.expires[files.id]; !expiry.IsZero() {
			next.deletions[block] = expiry
			if next.nextExpiry.IsZero() || expiry.Before(next.nextExpiry) {
				next.nextExpiry = expiry
			}
		}
	}
	next.version = blocksVersion(next.Blocks, next.deletions)
	return next, nil
}

// Warm starts opening the newest blocks after the caller publishes the snapshot.
func (s *BlockSource) Warm(snapshot *BlockSnapshot) {
	if s.lazy != nil {
		s.lazy.warm(snapshot)
	}
}

func (s *BlockSource) Close() error {
	if s.file != nil {
		return s.file.Close()
	}
	return s.lazy.close()
}

// ForQuery checks age without bucket IO. The caller retains the snapshot for
// as long as it uses the returned blocks.
func (s *BlockSnapshot) ForQuery(now time.Time) ([]*Block, error) {
	if err := checkIndexAge(now, s.indexTime, s.maxIndexAge); err != nil {
		return nil, err
	}
	if !s.scanTime.IsZero() && now.Sub(s.scanTime) > s.maxIndexAge {
		return nil, errors.New("stale tenant snapshot; refusing partial history")
	}
	if !expiredDeletion(s.nextExpiry, now) {
		return s.Blocks, nil
	}
	visible := make([]*Block, 0, len(s.Blocks))
	for _, block := range s.Blocks {
		if !expiredDeletion(s.deletions[block], now) {
			visible = append(visible, block)
		}
	}
	return visible, nil
}

// Version identifies the visible blocks returned by ForQuery, in read order.
// A deletion mark affects the version before expiry, and expiry removes the block.
func (s *BlockSnapshot) Version(visible []*Block) [sha256.Size]byte {
	if len(visible) == len(s.Blocks) {
		return s.version
	}
	return blocksVersion(visible, s.deletions)
}

// BlocksVersion identifies a pinned inventory of immutable TSDB blocks.
func BlocksVersion(blocks []*Block) [sha256.Size]byte {
	return blocksVersion(blocks, nil)
}

func blocksVersion(blocks []*Block, deletions map[*Block]time.Time) [sha256.Size]byte {
	h := sha256.New()
	for _, block := range blocks {
		// The ULID has fixed width and identifies an immutable TSDB block.
		_, _ = h.Write([]byte(block.ID()))
		if expiry := deletions[block]; !expiry.IsZero() {
			var mark [13]byte
			mark[0] = 1
			binary.LittleEndian.PutUint64(mark[1:], uint64(expiry.Unix()))
			binary.LittleEndian.PutUint32(mark[9:], uint32(expiry.Nanosecond()))
			_, _ = h.Write(mark[:])
		} else {
			_, _ = h.Write([]byte{0})
		}
	}
	return [sha256.Size]byte(h.Sum(nil))
}
