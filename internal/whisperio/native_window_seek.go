package whisperio

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	whisper "github.com/go-graphite/go-whisper"
)

// The optional index certifies classic slot addressing and an upper bound on
// timestamps. An upper bound may outlive a deleted point: in that case export
// uses the reference path rather than rejecting a potentially valid window.
// Old images without the index remain readable and use the reference path.
type classicWindowArchive struct{ base, high int64 }
type classicWindowIndex struct {
	archives []classicWindowArchive
	revision uint64
}

func classicWindowKey(id uint64) []byte { return append(continuationFilePrefix(id), 'w') }
func encodeClassicWindowIndex(index *classicWindowIndex) []byte {
	data := make([]byte, 9)
	data[0] = 2
	if index == nil {
		return data
	}
	binary.BigEndian.PutUint64(data[1:], index.revision)
	for _, a := range index.archives {
		data = binary.BigEndian.AppendUint32(data, uint32(a.base))
		data = binary.BigEndian.AppendUint32(data, uint32(a.high))
	}
	return data
}

func (c *ContinuationCodec) BindIndex(key, value []byte, revision uint64) []byte {
	if len(key) == 10 && key[0] == 'f' && key[9] == 'w' && len(value) >= 9 && value[0] == 2 {
		value = slices.Clone(value)
		binary.BigEndian.PutUint64(value[1:], revision)
	}
	return value
}

func (c *ContinuationCodec) CheckIndex(key, value []byte, revision uint64) []byte {
	if len(key) == 10 && key[0] == 'f' && key[9] == 'w' && len(value) > 9 && value[0] == 2 && binary.BigEndian.Uint64(value[1:]) != revision {
		return value[:9]
	}
	return value
}
func (f *continuationFile) loadClassicWindow() error {
	if f.data.windowLoaded {
		return nil
	}
	f.data.windowLoaded = true
	data, err := f.fs.kv.Get(classicWindowKey(f.data.id))
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(data) == 9 && data[0] == 2 {
		return nil
	}
	if len(data) != 9+8*len(f.data.layout.Archives) || data[0] != 2 {
		return store.ErrFormat
	}
	index := &classicWindowIndex{archives: make([]classicWindowArchive, len(f.data.layout.Archives)), revision: binary.BigEndian.Uint64(data[1:])}
	if v, ok := f.fs.kv.(store.ContinuationRevision); ok && index.revision != v.ContinuationRevision() {
		return nil
	}
	for ai := range index.archives {
		index.archives[ai] = classicWindowArchive{int64(binary.BigEndian.Uint32(data[9+8*ai:])), int64(binary.BigEndian.Uint32(data[13+8*ai:]))}
		if index.archives[ai].base > index.archives[ai].high {
			return store.ErrFormat
		}
	}
	f.data.windowIndex = index
	return nil
}

func (f *continuationFile) trackClassicWindow(key []byte, block *store.PointBlock) error {
	if f.data.layout.Compressed || len(key) != 20 || key[9] != 'p' {
		return nil
	}
	if err := f.loadClassicWindow(); err != nil {
		return err
	}
	if f.data.windowIndex == nil {
		return nil
	}
	f.data.windowDirty = true
	ai, group := int(binary.BigEndian.Uint16(key[10:])), int(binary.BigEndian.Uint32(key[16:]))
	if ai >= len(f.data.layout.Archives) {
		return store.ErrFormat
	}
	r := f.data.layout.Archives[ai]
	a := &f.data.windowIndex.archives[ai]
	for i, p := range block.Points {
		if block.Present[i/64]&(1<<uint(i%64)) == 0 {
			continue
		}
		if a.base == 0 && group == 0 && i == 0 {
			a.base = p.Timestamp
			f.data.windowDirty = true
		}
		slot := ((p.Timestamp-a.base)/int64(r.Step)%int64(r.Count) + int64(r.Count)) % int64(r.Count)
		if a.base <= 0 || p.Timestamp <= 0 || p.Timestamp > math.MaxUint32 || p.Timestamp%int64(r.Step) != 0 || slot != int64(group*128+i) {
			f.data.windowIndex, f.data.windowDirty = nil, true
			return nil
		}
		if p.Timestamp > a.high {
			a.high = p.Timestamp
			f.data.windowDirty = true
		}
	}
	return nil
}

func openWindowClassic(kv store.ContinuationIO, m store.Metadata, clock func() time.Time) (*continuationFile, string, error) {
	fs := newContinuationFiles(kv, true).withClock(clock)
	if err := fs.prefetchNames(); err != nil {
		return nil, "", err
	}
	if len(fs.names) != 1 || fs.names[filepath.Base(fs.main())] == 0 {
		return nil, store.NativeWindowFallbackOwnership, nil
	}
	w, err := whisper.OpenWithOptions(fs.main(), continuationOptions(fs, clock))
	if err != nil {
		return nil, "", err
	}
	defer w.Close()
	if err := continuationPolicy(w, m); err != nil {
		return nil, "", err
	}
	f := w.StorageFile().(*continuationFile)
	if f.data.layout.Compressed {
		return nil, store.NativeWindowFallbackCompressed, nil
	}
	if err := f.loadClassicWindow(); err != nil {
		return nil, "", err
	}
	if f.data.windowIndex == nil {
		return nil, store.NativeWindowFallbackIndex, nil
	}
	return f, "", nil
}

// Visit at most the distinct circular groups covering the requested interval.
// The index certifies the mapping for every stored cell, including references.
func visitClassicWindowGroups(ctx context.Context, a whisper.StorageArchiveLayout, base, from, until int64, visit func(int) error) error {
	if base == 0 {
		return nil
	}
	step, count := int64(a.Step), int64(a.Count)
	first := (from + step - 1) / step * step
	visited := make(map[int]bool)
	for ts, n := first, int64(0); ts < until && n < count; {
		if err := ctx.Err(); err != nil {
			return err
		}
		slot := int(((ts-base)/step%count + count) % count)
		group := slot / 128
		if !visited[group] {
			visited[group] = true
			if err := visit(group); err != nil {
				return err
			}
		}
		advance := min(int64(128-slot%128), count-int64(slot), count-n)
		ts += advance * step
		n += advance
	}
	return nil
}

func classicWindowPoints(ctx context.Context, f *continuationFile, ai int, from, until int64) ([]store.Point, error) {
	a := f.data.layout.Archives[ai]
	var points []store.Point
	err := visitClassicWindowGroups(ctx, a, f.data.windowIndex.archives[ai].base, from, until, func(group int) error {
		block, err := f.classicGroup(ai, a, group, false)
		if err != nil {
			return err
		}
		for i, p := range block.Points {
			if block.Present[i/64]&(1<<uint(i%64)) != 0 && p.Timestamp >= from && p.Timestamp < until {
				points = append(points, p)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(points, func(a, b store.Point) int {
		if a.Timestamp < b.Timestamp {
			return -1
		}
		if a.Timestamp > b.Timestamp {
			return 1
		}
		return 0
	})
	return points, nil
}

func (c *ContinuationCodec) seekNativeWindow(ctx context.Context, kv store.ContinuationIO, m store.Metadata, clock func() time.Time, window store.NativeWindow) (store.Snapshot, []store.NativeWindowSkip, bool, error) {
	f, reason, err := openWindowClassic(kv, m, clock)
	if err != nil || reason != "" {
		return store.Snapshot{}, nil, false, err
	}
	if len(f.data.layout.Archives) != len(m.Retentions) {
		return store.Snapshot{}, nil, false, store.ErrFormat
	}
	snapshot := store.Snapshot{Metadata: m, Archives: make([]store.Archive, len(m.Retentions))}
	maxStep := int64(m.Retentions[len(m.Retentions)-1].Step)
	from, until := window.From/maxStep*maxStep, (window.Until+maxStep-1)/maxStep*maxStep
	for ai, r := range m.Retentions {
		a := f.data.layout.Archives[ai]
		if a.Step != r.Step || a.Count != r.Count {
			return store.Snapshot{}, nil, false, store.ErrFormat
		}
		if f.data.windowIndex.archives[ai].high >= window.From+int64(r.Step)*int64(r.Count) {
			return store.Snapshot{}, nil, false, nil
		}
		points, err := classicWindowPoints(ctx, f, ai, from, until)
		if err != nil {
			return store.Snapshot{}, nil, false, err
		}
		snapshot.Archives[ai] = store.Archive{Retention: r, Points: points}
	}
	snapshot, skips, err := store.SelectNativeWindow(snapshot, window, clock().Unix())
	return snapshot, skips, true, err
}

// PlanNativeWindowPatch keeps the existing generation and writes only groups
// that contain incoming timestamps. It does not propagate across archives.
// The store applies these private writes together with a revision-checked piece.
// The donor snapshot is decoded only for a survivor that supports seek patches.
func (c *ContinuationCodec) PlanNativeWindowPatch(ctx context.Context, kv store.ContinuationIO, target store.Metadata, loadSource func() (store.Snapshot, error), clock func() time.Time, window store.NativeWindow) ([]store.RelayoutKV, store.NativeCombineClass, bool, error) {
	return planNativeWindowPatch(ctx, kv, target, loadSource, clock, window, false)
}

// PlanNativeWindowDirectPatch omits unchanged groups from the atomic batch.
func (c *ContinuationCodec) PlanNativeWindowDirectPatch(ctx context.Context, kv store.ContinuationIO, target store.Metadata, loadSource func() (store.Snapshot, error), clock func() time.Time, window store.NativeWindow) ([]store.RelayoutKV, store.NativeCombineClass, bool, error) {
	return planNativeWindowPatch(ctx, kv, target, loadSource, clock, window, true)
}

func planNativeWindowPatch(ctx context.Context, kv store.ContinuationIO, target store.Metadata, loadSource func() (store.Snapshot, error), clock func() time.Time, window store.NativeWindow, changedOnly bool) ([]store.RelayoutKV, store.NativeCombineClass, bool, error) {
	class := store.NativeCombineClass{Archives: len(target.Retentions)}
	f, reason, err := openWindowClassic(kv, target, clock)
	if err != nil || reason != "" {
		class.WindowFallback = reason
		return nil, class, false, err
	}
	source, err := loadSource()
	if err != nil {
		return nil, class, false, err
	}
	if len(f.data.layout.Archives) != len(source.Archives) {
		return nil, class, false, store.ErrFormat
	}
	now := clock().Unix()
	overlay := newContinuationOverlay(kv)
	f.fs.kv = overlay
	for ai, archive := range source.Archives {
		a := f.data.layout.Archives[ai]
		if a.Step != archive.Retention.Step || a.Count != archive.Retention.Count {
			return nil, class, false, store.ErrFormat
		}
		base := f.data.windowIndex.archives[ai].base
		if base == 0 {
			if len(archive.Points) == 0 {
				continue
			}
			base = archive.Points[0].Timestamp
			f.data.windowIndex.archives[ai].base = base
		}
		type windowGroup struct {
			block *store.PointBlock
			dirty bool
		}
		groups := make(map[int]windowGroup)
		groupFor := func(index int) (windowGroup, error) {
			group, ok := groups[index]
			if ok {
				return group, nil
			}
			var err error
			group.block, err = f.classicGroup(ai, a, index, true)
			groups[index] = group
			return group, err
		}
		// The reference union removes target NaNs inside the window, including
		// timestamps absent from the donor. Outside NaN payloads remain exact.
		err := visitClassicWindowGroups(ctx, a, base, window.From, window.Until, func(index int) error {
			group, err := groupFor(index)
			if err != nil {
				return err
			}
			for i, p := range group.block.Points {
				if group.block.Present[i/64]&(1<<uint(i%64)) == 0 || !window.Contains(p.Timestamp) || !math.IsNaN(p.Value) {
					continue
				}
				group.block.Present[i/64] &^= 1 << uint(i%64)
				group.block.Points[i] = store.Point{}
				group.dirty = true
			}
			groups[index] = group
			return nil
		})
		if err != nil {
			return nil, class, false, err
		}
		for _, p := range archive.Points {
			if err := ctx.Err(); err != nil {
				return nil, class, false, err
			}
			if !window.Contains(p.Timestamp) || p.Timestamp%int64(a.Step) != 0 || math.IsNaN(p.Value) {
				class.WindowFallback = store.NativeWindowFallbackCells
				return nil, class, false, nil
			}
			slot := int(((p.Timestamp-base)/int64(a.Step)%int64(a.Count) + int64(a.Count)) % int64(a.Count))
			group, err := groupFor(slot / 128)
			if err != nil {
				return nil, class, false, err
			}
			if !changedOnly {
				group.dirty = true
				groups[slot/128] = group
			}
			block := group.block
			i := slot % 128
			if block.Present[i/64]&(1<<uint(i%64)) != 0 {
				old := block.Points[i]
				if !window.Contains(old.Timestamp) {
					if !store.PreferArchiveTimestamp(p.Timestamp, old.Timestamp, archive.Retention, now) {
						if store.ExpiredNativeWindowAlias(p.Timestamp, old.Timestamp, archive.Retention, now) {
							class.WindowExpiredPoints++
							continue
						}
						return nil, class, false, fmt.Errorf("window would evict newer out-of-window archive %d point %d: %w", ai, old.Timestamp, store.ErrConflict)
					}
					class.StaleEvictedPoints++
				}
				// Only this explicit import may repair an equal-time Inf. Normal
				// live writes and ring-owner ordering retain their precedence.
				keepEqual := old.Timestamp == p.Timestamp && !math.IsNaN(old.Value) && !store.PreferFiniteFill(p.Value, old.Value)
				if !store.PreferArchiveTimestamp(p.Timestamp, old.Timestamp, archive.Retention, now) || keepEqual {
					continue
				}
			}
			block.Present[i/64] |= 1 << uint(i%64)
			block.Points[i] = p
			group.dirty = true
			groups[slot/128] = group
			class.WindowCopiedPoints++
			f.allocateClassicPages(a.Offset+slot*12, a.Offset+slot*12+12)
		}
		for index, group := range groups {
			if !group.dirty {
				continue
			}
			if err := f.setPointBlock(continuationBodyKey(f.data.id, 'p', ai, 0, index), group.block); err != nil {
				return nil, class, false, err
			}
		}
	}
	f.fs.readOnly = false
	f.data.windowDirty = true // Publication advances the owning revision even for an empty patch.
	if err := f.fs.flush(); err != nil {
		return nil, class, false, err
	}
	if len(overlay.prefixes) != 0 {
		class.WindowFallback = store.NativeWindowFallbackOwnership
		return nil, class, false, nil
	}
	writes := make([]store.RelayoutKV, 0, len(overlay.values))
	for key, value := range overlay.values {
		writes = append(writes, store.RelayoutKV{Key: []byte(key), Value: value})
	}
	for key := range overlay.deleted {
		writes = append(writes, store.RelayoutKV{Key: []byte(key)})
	}
	class.CombinedBlocks = len(writes)
	return writes, class, true, nil
}
