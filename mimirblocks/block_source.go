package mimirblocks

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// BlockSource refreshes one tenant. Its caller serializes Sync and Close
// and keeps the blocks of previous alive until Sync returns.
type BlockSource struct {
	bucket  Bucket
	file    *FileBucket
	s3      *S3Bucket
	s3cfg   S3Config
	pages   *pageCache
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
		src.bucket, src.s3, src.s3cfg = bucket, bucket, *s3cfg
		src.pages = newPageCache(s3cfg.PageCacheBytes)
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
	if s.s3 != nil {
		counts.MimirSparseHits = s.s3.mimirSparseHits.Load()
		counts.MimirSparseFallbacks = s.s3.mimirSparseFallbacks.Load()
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
	var retained []*Block
	for _, files := range inventory.files {
		if s.cutover != nil && files.min >= *s.cutover {
			continue
		}
		if previous != nil {
			if old := previous.byID[files.id]; old != nil {
				if old.min != files.min || old.max != files.max {
					return nil, fmt.Errorf("block %s: immutable time range changed", files.id)
				}
				next.byID[files.id] = old
				retained = append(retained, old)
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
	if len(additions) != 0 {
		opened, err := s.open(ctx, additions, retained)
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
	return next, nil
}

func (s *BlockSource) open(ctx context.Context, files []blockFiles, retained []*Block) ([]*Block, error) {
	if s.s3 == nil {
		return openFileBlocks(ctx, s.file, files, &s.discovery)
	}
	if s.pages.disk == nil && s.s3cfg.DiskPageCacheBytes > 0 {
		// The source holds one reference even if all its blocks are dropped.
		if err := attachDiskPages(s.pages, s.s3cfg, 1); err != nil {
			return nil, err
		}
	}
	return openS3Files(ctx, s.s3, s.s3cfg, files, s.pages, retained, &s.discovery)
}

func (s *BlockSource) Close() error {
	if s.file != nil {
		return s.file.Close()
	}
	var err error
	if s.pages.disk != nil {
		err = s.pages.disk.release()
	}
	if s.pages.sections != nil {
		err = errors.Join(err, s.pages.sections.release())
	}
	return err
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
