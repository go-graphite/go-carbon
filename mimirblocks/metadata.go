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
	id       string
	min, max int64
	segments []string
}

func inventory(ctx context.Context, bucket Bucket) ([]blockFiles, error) {
	keys, err := bucket.List(ctx, "")
	if err != nil {
		return nil, err
	}
	segments := make(map[string][]string)
	var blocks []blockFiles
	for _, key := range keys {
		dir, name := path.Split(key)
		dir = strings.TrimSuffix(dir, "/")
		if id, ok := strings.CutSuffix(dir, "/chunks"); ok && !strings.Contains(id, "/") {
			segments[id] = append(segments[id], name)
		}
		if name != "meta.json" || strings.Contains(dir, "/") {
			continue
		}
		if _, err := ulid.ParseStrict(dir); err != nil {
			continue
		}
		data, err := bucket.Get(ctx, key, 0, -1)
		if err != nil {
			return nil, err
		}
		var meta blockMeta
		if err := json.Unmarshal(data, &meta); err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}
		if meta.Version != 1 || meta.ID.String() != dir ||
			meta.MinTime == nil || meta.MaxTime == nil || *meta.MinTime >= *meta.MaxTime {
			return nil, fmt.Errorf("%s: invalid TSDB block metadata", key)
		}
		blocks = append(blocks, blockFiles{id: dir, min: *meta.MinTime, max: *meta.MaxTime})
	}
	for i := range blocks {
		files := &blocks[i]
		for _, name := range segments[files.id] {
			if isChunkSegment(name) {
				files.segments = append(files.segments, name)
			}
		}
		slices.Sort(files.segments)
		for j, name := range files.segments {
			if name != fmt.Sprintf("%06d", j+1) {
				return nil, fmt.Errorf("block %s: unexpected chunk segment %q", files.id, name)
			}
		}
	}
	slices.SortFunc(blocks, func(a, b blockFiles) int {
		return cmp.Or(cmp.Compare(a.min, b.min), strings.Compare(a.id, b.id))
	})
	return blocks, ctx.Err()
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
	for _, meta := range files {
		block, err := openBlock(ctx, bucket, meta)
		if err != nil {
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
		err = errors.Join(err, block.Close())
	}
	return err
}
