package whisperio

import (
	"context"
	"fmt"
	"math"
	"os"
	"sync"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	whisper "github.com/go-graphite/go-whisper"
)

// RestoreArchives writes a canonical continuation with independently
// authoritative archives. A live resize's target-wins union cannot be replayed
// through Update: that propagates base points over authoritative coarse values.
// Disjoint transfers retain their original compressed writer state verbatim.
func (c *ContinuationCodec) RestoreArchives(ctx context.Context, kv store.ContinuationIO, snapshot store.Snapshot, clock func() time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// The importer canonicalizes timestamps and ring aliases before calling
	// us. Fail closed if a different caller cannot fit its exact image in a
	// classic ring; truncating an off-grid distance silently moves points.
	if len(snapshot.Archives) != len(snapshot.Metadata.Retentions) {
		return fmt.Errorf("restore archive count differs from metadata")
	}
	bases := make([]int64, len(snapshot.Archives))
	ordered := make([]bool, len(snapshot.Archives))
	for ai, archive := range snapshot.Archives {
		r := archive.Retention
		if r != snapshot.Metadata.Retentions[ai] || r.Step <= 0 || r.Count <= 0 {
			return fmt.Errorf("restore archive %d invalid retention", ai)
		}
		var err error
		bases[ai], ordered[ai], err = validateRestoreSlots(ai, archive)
		if err != nil {
			return err
		}
	}
	fs := newContinuationFiles(kv, false).withClock(clock)
	options := continuationOptions(fs, clock)
	options.Compressed = false
	retentions := make([]whisper.Retention, len(snapshot.Metadata.Retentions))
	for i, r := range snapshot.Metadata.Retentions {
		retentions[i] = whisper.NewRetention(r.Step, r.Count)
	}
	w, err := whisper.CreateWithOptions(fs.main(), whisper.NewRetentionsNoPointer(retentions), whisper.AggregationMethod(snapshot.Metadata.AggregationMethod), snapshot.Metadata.XFilesFactor, options)
	if err != nil {
		return err
	}
	defer w.Close()
	file, err := fs.OpenFile(fs.main(), os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer file.Close()
	f := file.(*continuationFile)
	f.data.windowIndex = &classicWindowIndex{archives: make([]classicWindowArchive, len(snapshot.Archives)), revision: snapshot.Metadata.Revision}
	f.data.windowLoaded, f.data.windowDirty = true, true
	for ai, base := range bases {
		f.data.windowIndex.archives[ai].base = base
	}
	layout := w.StorageLayout()
	for ai, archive := range snapshot.Archives {
		// Classic Fetch uses physical slot zero as the ring's timestamp anchor.
		// An absolute epoch slot can leave that slot empty in a sparse archive.
		base := bases[ai]
		if ordered[ai] {
			if err := f.restoreOrderedArchive(ctx, ai, layout.Archives[ai].Offset, archive, base); err != nil {
				return err
			}
			continue
		}
		groups := make(map[int]*store.PointBlock)
		for _, p := range archive.Points {
			if err := ctx.Err(); err != nil {
				return err
			}
			slot := int((p.Timestamp-base)/int64(archive.Retention.Step)) % archive.Retention.Count
			block := groups[slot/128]
			if block == nil {
				block = &store.PointBlock{}
				groups[slot/128] = block
			}
			offset := slot % 128
			block.Present[offset/64] |= uint64(1) << uint(offset%64)
			block.Points[offset] = p
			f.allocateClassicPages(layout.Archives[ai].Offset+slot*12, layout.Archives[ai].Offset+slot*12+12)
		}
		for index, block := range groups {
			if err := f.setPointBlock(continuationBodyKey(f.data.id, 'p', ai, 0, index), block); err != nil {
				return err
			}
		}
	}
	if err := w.Close(); err != nil {
		return err
	}
	return fs.flush()
}

// A timestamp-ordered archive covering less than one ring visits each group
// once, so it only needs one mutable block until that group is written.
func (f *continuationFile) restoreOrderedArchive(ctx context.Context, ai, start int, archive store.Archive, base int64) error {
	var block store.PointBlock
	group := -1
	for _, p := range archive.Points {
		if err := ctx.Err(); err != nil {
			return err
		}
		slot := int((p.Timestamp - base) / int64(archive.Retention.Step))
		if next := slot / 128; next != group {
			if group >= 0 {
				if err := f.setPointBlock(continuationBodyKey(f.data.id, 'p', ai, 0, group), &block); err != nil {
					return err
				}
				block = store.PointBlock{}
			}
			group = next
		}
		i := slot % 128
		block.Present[i/64] |= uint64(1) << uint(i%64)
		block.Points[i] = p
		f.allocateClassicPages(start+slot*12, start+slot*12+12)
	}
	if group >= 0 {
		return f.setPointBlock(continuationBodyKey(f.data.id, 'p', ai, 0, group), &block)
	}
	return nil
}

var restoreSlotPool = sync.Pool{New: func() any { return make(map[int64]bool) }}

func validateRestoreSlots(ai int, archive store.Archive) (base int64, ordered bool, err error) {
	r := archive.Retention
	if len(archive.Points) == 0 {
		return 0, true, nil
	}
	base, ordered = archive.Points[0].Timestamp, true
	var previous int64
	for _, p := range archive.Points {
		if p.Timestamp <= 0 || p.Timestamp > math.MaxUint32 || p.Timestamp%int64(r.Step) != 0 {
			return 0, false, fmt.Errorf("restore archive %d timestamp %d is not on its grid", ai, p.Timestamp)
		}
		base = min(base, p.Timestamp)
		ordered = ordered && previous < p.Timestamp
		previous = p.Timestamp
	}
	if ordered && (previous-base)/int64(r.Step) < int64(r.Count) {
		return base, true, nil
	}
	seen := restoreSlotPool.Get().(map[int64]bool)
	defer func() {
		if len(seen) <= 1<<18 {
			clear(seen)
			restoreSlotPool.Put(seen)
		}
	}()
	for _, p := range archive.Points {
		slot := p.Timestamp / int64(r.Step) % int64(r.Count)
		if seen[slot] {
			return 0, false, fmt.Errorf("restore archive %d has aliased ring slots", ai)
		}
		seen[slot] = true
	}
	return base, false, nil
}
