package whisperio

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"slices"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	whisper "github.com/go-graphite/go-whisper"
)

// RestoreNativeWindow rebuilds the longer archives and carries the
// survivor's existing short-archive groups and buffers verbatim.
func (c *ContinuationCodec) RestoreNativeWindow(ctx context.Context, target, out store.ContinuationIO, snap store.Snapshot, clock func() time.Time, skipArchives int) error {
	before := newContinuationFiles(target, true).withClock(clock)
	if err := before.prefetchNames(); err != nil {
		return err
	}
	main := filepath.Base(before.main())
	if before.names[main] == 0 {
		return store.ErrFormat
	}
	old, err := before.load(main)
	if err != nil {
		return err
	}
	snap.Archives = slices.Clone(snap.Archives)
	for i := range skipArchives {
		snap.Archives[i].Points = nil
	}
	if old.layout.Compressed {
		return c.restoreCompressedWindow(ctx, before, old, out, snap, clock, skipArchives)
	}
	if len(before.names) != 1 {
		return store.ErrConflict
	}
	if err := c.RestoreArchives(ctx, out, snap, clock); err != nil {
		return err
	}
	after := newContinuationFiles(out, false).withClock(clock)
	next, err := after.load(main)
	if err != nil {
		return err
	}
	if !slices.Equal(old.layout.Archives, next.layout.Archives) {
		return store.ErrFormat
	}
	if err := copyWindowArchiveKeys(ctx, target, out, old.id, next.id, skipArchives, "parR", false); err != nil {
		return err
	}
	// Allocation lives in the shared file manifest. Include pages in the
	// skipped prefix, including the page shared with the first long archive.
	cutoff := next.layout.Archives[skipArchives].Offset
	for page := range old.pages {
		if int(page)*4096 < cutoff {
			next.pages[page] = true
		}
	}
	next.references = old.references
	next.dirty = true

	// An old image without a revision-bound index must remain unindexed.
	// Certifying the rebuilt long archives cannot certify the old short ones.
	a := &continuationFile{fs: before, data: old}
	if err := a.loadClassicWindow(); err != nil {
		return err
	}
	b := &continuationFile{fs: after, data: next}
	if err := b.loadClassicWindow(); err != nil {
		return err
	}
	if old.windowIndex == nil || next.windowIndex == nil {
		next.windowIndex = nil
	} else {
		copy(next.windowIndex.archives[:skipArchives], old.windowIndex.archives)
	}
	next.windowDirty = true
	return after.flush()
}

// The compressed main file owns the encoder state and unfinished rollups.
// Build the long archives independently, then transplant their regions.
// Short archive block descriptors, values, and buffers are copied verbatim;
// only their absolute addresses in the Whisper header can move.
func (c *ContinuationCodec) restoreCompressedWindow(ctx context.Context, before *continuationFiles, old *continuationFileData, out store.ContinuationIO, snap store.Snapshot, clock func() time.Time, skip int) error {
	after := newContinuationFiles(out, false).withClock(clock)
	options := continuationOptions(after, clock)
	sidecarName := filepath.Base(whisper.OutOfOrderSidecarPath(before.main()))
	if len(before.names) > 2 || len(before.names) == 2 && before.names[sidecarName] == 0 ||
		len(old.header) < compressedWindowMetaSize || old.header[18] != 1 {
		return store.ErrConflict
	}
	options.PointsPerBlock = int(binary.BigEndian.Uint32(old.header[31:35]))
	if options.PointsPerBlock <= 0 {
		return store.ErrFormat
	}
	retentions := make([]whisper.Retention, len(snap.Archives))
	for i, a := range snap.Archives {
		retentions[i] = whisper.NewRetention(a.Retention.Step, a.Retention.Count)
		// Reserve worst-case space so even sparse, irregular long archives
		// fit without growing the temporary compressed image.
		if i >= skip {
			retentions[i].SetAvgCompressedPointSize(16)
		}
	}
	w, err := whisper.CreateWithOptions(after.main(), whisper.NewRetentionsNoPointer(retentions), whisper.AggregationMethod(snap.Metadata.AggregationMethod), snap.Metadata.XFilesFactor, options)
	if err != nil {
		return err
	}
	defer w.Close()
	for ai := skip; ai < len(snap.Archives); ai++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		points := make([]whisper.TimeSeriesPoint, len(snap.Archives[ai].Points))
		for j, p := range snap.Archives[ai].Points {
			points[j] = whisper.TimeSeriesPoint{Time: int(p.Timestamp), Value: p.Value}
		}
		if err := w.AppendArchivePoints(ai, points); err != nil {
			return err
		}
	}
	next := w.StorageFile().(*continuationFile).data
	if err := w.Close(); err != nil {
		return err
	}
	if err := spliceCompressedWindowHeader(old, next, skip); err != nil {
		return err
	}
	if err := copyWindowArchiveKeys(ctx, before.kv, out, old.id, next.id, skip, "bc", true); err != nil {
		return err
	}
	sidecar, err := before.load(sidecarName)
	if err == nil {
		// Long sidecar cells are already represented in the merged long
		// snapshot. Preserve the skipped archives' sidecar groups and header.
		if sidecar.layout.Compressed || sidecar.references {
			return store.ErrConflict
		}
		dst, err := after.create(sidecarName)
		if err != nil {
			return err
		}
		id := dst.id
		*dst = *sidecar
		dst.id, dst.refs, dst.dirty = id, 0, true
		dst.sidecarCount = nil
		dst.windowIndex, dst.windowDirty = nil, true
		if err := copyWindowArchiveKeys(ctx, before.kv, out, sidecar.id, dst.id, skip, "p", false); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := after.flush(); err != nil {
		return err
	}
	// The skipped buffers are visible to Whisper's live coarse rollups.
	// Verify the private candidate with the same snapshot reader as #1818
	// before publishing, so a retained rollup cannot mask a filled owner.
	got, err := c.snapshotArchives(ctx, out, snap.Metadata, clock, nil, skip)
	if err != nil {
		return err
	}
	if err := store.EqualSnapshots(snap, got); err != nil {
		return fmt.Errorf("compressed window restore changes archive points (%w): %w", err, store.ErrConflict)
	}
	return nil
}

const (
	compressedWindowMetaSize    = 63
	compressedWindowArchiveSize = 128
	compressedWindowRangeSize   = 16
	compressedWindowCRCOffset   = 43
	compressedWindowTailOffset  = 68
)

func spliceCompressedWindowHeader(old, next *continuationFileData, skip int) error {
	layout := next.layout
	archives := len(layout.Archives)
	if len(old.layout.Archives) != archives {
		return store.ErrFormat
	}
	fixedSize := compressedWindowMetaSize + compressedWindowArchiveSize*archives
	if len(old.header) < fixedSize || len(next.header) < fixedSize || next.header[18] != 1 {
		return store.ErrFormat
	}
	layout.Archives = slices.Clone(layout.Archives)
	header := slices.Clone(old.header[:fixedSize])
	oldAt, nextAt := fixedSize, fixedSize
	for ai := range layout.Archives {
		a, b := old.layout.Archives[ai], next.layout.Archives[ai]
		if a.Step != b.Step || a.Count != b.Count {
			return store.ErrFormat
		}
		buffer := 0
		if ai+1 < archives {
			buffer = layout.Archives[ai+1].Step / a.Step * 24
		}
		oldEnd := oldAt + a.BlockCount*compressedWindowRangeSize + buffer
		nextEnd := nextAt + b.BlockCount*compressedWindowRangeSize + buffer
		if oldEnd > len(old.header) || nextEnd > len(next.header) {
			return store.ErrFormat
		}
		at := compressedWindowMetaSize + ai*compressedWindowArchiveSize
		if ai < skip {
			header = append(header, old.header[oldAt:oldEnd]...)
			layout.Archives[ai] = a
		} else {
			copy(header[at:at+compressedWindowArchiveSize], next.header[at:at+compressedWindowArchiveSize])
			header = append(header, next.header[nextAt:nextEnd]...)
		}
		oldAt, nextAt = oldEnd, nextEnd
	}
	if oldAt != len(old.header) || nextAt != len(next.header) {
		return store.ErrFormat
	}
	layout.HeaderSize = len(header)
	offset := int64(layout.HeaderSize)
	for ai, a := range layout.Archives {
		at := compressedWindowMetaSize + ai*compressedWindowArchiveSize
		tail := int64(binary.BigEndian.Uint32(header[at+compressedWindowTailOffset:])) - int64(a.Offset) + offset
		if offset > math.MaxUint32 || tail < offset || tail > math.MaxUint32 {
			return store.ErrFormat
		}
		binary.BigEndian.PutUint32(header[at:], uint32(offset))
		binary.BigEndian.PutUint32(header[at+compressedWindowTailOffset:], uint32(tail))
		layout.Archives[ai].Offset = int(offset)
		offset += int64(a.BlockCount) * int64(a.BlockSize)
	}
	if offset > math.MaxInt || offset > math.MaxUint32 {
		return store.ErrConflict
	}
	layout.Size = int(offset)
	if err := validateContinuationLayout(layout); err != nil {
		return err
	}
	clear(header[compressedWindowCRCOffset : compressedWindowCRCOffset+4])
	binary.BigEndian.PutUint32(header[compressedWindowCRCOffset:], crc32.ChecksumIEEE(header))
	next.layout, next.header, next.dirty = layout, header, true
	return nil
}

func copyWindowArchiveKeys(ctx context.Context, in, out store.ContinuationIO, from, to uint64, skip int, kinds string, bucketed bool) error {
	for i := range skip {
		for _, kind := range []byte(kinds) {
			prefix := continuationBlockPrefix(from, kind, i, 0)[:12]
			copyKeys := func(prefix []byte, fileOffset int) error {
				return in.Visit(prefix, func(k, v []byte) error {
					if err := ctx.Err(); err != nil {
						return err
					}
					key := slices.Clone(k)
					binary.BigEndian.PutUint64(key[fileOffset:], to)
					return out.Set(key, v)
				})
			}
			if err := copyKeys(prefix, 1); err != nil {
				return err
			}
			if bucketed && kind == 'c' {
				buckets, err := continuationBuckets(in, continuationBlockPrefix(from, 'b', i, 0)[:12])
				if err != nil {
					return err
				}
				for _, bucket := range buckets {
					if err := copyKeys(store.ContinuationBucketKey(bucket, prefix), 6); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}
