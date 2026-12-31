package mimirblocks

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"

	"github.com/oklog/ulid/v2"
)

type blockMeta struct {
	ID      ulid.ULID `json:"ulid"`
	Version int       `json:"version"`
	MinTime *int64    `json:"minTime"`
	MaxTime *int64    `json:"maxTime"`
}

type blockFiles struct {
	id              string
	min, max        int64
	segments        []string
	segmentCount    int
	mimirSparseSize int64
}

func inventory(ctx context.Context, bucket Bucket) ([]blockFiles, error) {
	keys, err := bucket.List(ctx, "")
	if err != nil {
		return nil, err
	}
	return scanInventory(ctx, bucket, keys, nil, 1, nil)
}

func scanInventory(ctx context.Context, bucket Bucket, keys []string, dropped map[string]bool, concurrency int, discovery *blockDiscovery) ([]blockFiles, error) {
	segments := make(map[string][]string)
	var blocks []blockFiles
	for _, key := range keys {
		dir, name := path.Split(key)
		dir = strings.TrimSuffix(dir, "/")
		if id, ok := strings.CutSuffix(dir, "/chunks"); ok && !strings.Contains(id, "/") {
			segments[id] = append(segments[id], name)
		}
		if name != "meta.json" || strings.Contains(dir, "/") || dropped[dir] {
			continue
		}
		if _, err := ulid.ParseStrict(dir); err != nil {
			continue
		}
		blocks = append(blocks, blockFiles{id: dir})
	}
	blocks, err := fetchBlockMetadata(ctx, blocks, concurrency, discovery, func(ctx context.Context, files *blockFiles) error {
		meta, raw, err := readBlockMeta(ctx, bucket, files.id, discovery)
		if err != nil {
			return err
		}
		files.min, files.max = *meta.MinTime, *meta.MaxTime
		files.mimirSparseSize = listedMimirSparseSize(raw)
		for _, name := range segments[files.id] {
			if isChunkSegment(name) {
				files.segments = append(files.segments, name)
			}
		}
		return sortSegments(files)
	})
	if err != nil {
		return nil, err
	}
	sortBlocks(blocks)
	return blocks, nil
}

func readBlockMeta(ctx context.Context, bucket Bucket, id string, discovery *blockDiscovery) (blockMeta, []byte, error) {
	key := path.Join(id, "meta.json")
	var meta blockMeta
	if discovery != nil {
		discovery.metaGets.Add(1)
	}
	data, err := bucket.Get(ctx, key, 0, -1)
	if err != nil {
		return meta, nil, fmt.Errorf("%s: %w", key, err)
	}
	if err := json.Unmarshal(data, &meta); err != nil {
		return meta, nil, fmt.Errorf("%s: %w", key, err)
	}
	if meta.Version != 1 || meta.ID.String() != id ||
		meta.MinTime == nil || meta.MaxTime == nil || *meta.MinTime >= *meta.MaxTime {
		return meta, nil, fmt.Errorf("%s: invalid TSDB block metadata", key)
	}
	return meta, data, nil
}

func sortSegments(files *blockFiles) error {
	slices.Sort(files.segments)
	for j, name := range files.segments {
		if name != fmt.Sprintf("%06d", j+1) {
			return fmt.Errorf("block %s: unexpected chunk segment %q", files.id, name)
		}
	}
	return nil
}

func sortBlocks(blocks []blockFiles) {
	slices.SortFunc(blocks, func(a, b blockFiles) int {
		return cmp.Or(cmp.Compare(a.min, b.min), strings.Compare(a.id, b.id))
	})
}

// OpenBlocks opens a startup snapshot of complete TSDB blocks in a file bucket.
// The caller owns the returned blocks. A failure closes all opened resources.
func OpenBlocks(ctx context.Context, dir string) (blocks []*Block, err error) {
	bucket, err := OpenFileBucket(dir)
	if err != nil {
		return nil, err
	}
	defer bucket.Close()
	files, err := inventory(ctx, bucket)
	if err != nil {
		return nil, err
	}
	return openFileBlocks(ctx, bucket, files, nil)
}

func openFileBlocks(ctx context.Context, bucket *FileBucket, files []blockFiles, discovery *blockDiscovery) (blocks []*Block, err error) {
	for _, meta := range files {
		block, err := openBlock(ctx, bucket, meta)
		if err != nil {
			if _, missing := errors.AsType[*missingBlockObject](err); missing && discovery.skip(meta.id, err) {
				blocks = append(blocks, nil)
				continue
			}
			return nil, errors.Join(fmt.Errorf("block %s: %w", meta.id, err), closeBlocks(blocks))
		}
		blocks = append(blocks, block)
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, closeBlocks(blocks))
	}
	return blocks, nil
}

func closeBlocks(blocks []*Block) error {
	var err error
	for _, block := range blocks {
		if block != nil {
			err = errors.Join(err, block.Close())
		}
	}
	return err
}
