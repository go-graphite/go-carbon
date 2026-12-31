package prompart

import (
	"bytes"
	"cmp"
	"container/heap"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"sort"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

const floatArchiveStream = "prometheus-archive"
const floatArchivePartBytes = 768 << 20

// ArchiveEligible reports whether all samples in this seal are older than
// the maintenance cutoff. Auxiliary-only seals have no sample bounds.
func (s FloatSeal) ArchiveEligible(cutoff int64) bool {
	for _, block := range s.blocks {
		if block.parts[0].desc.MaxMS >= cutoff {
			return false
		}
	}
	return true
}

// ArchiveInputBytes reports the encoded sample and index bytes of a seal,
// including parts whose payloads have been evicted from the writer cache.
func (s FloatSeal) ArchiveInputBytes() uint64 {
	var size uint64
	for _, block := range s.blocks {
		for i := range block.parts {
			for _, file := range block.parts[i].desc.Files {
				size += file.Bytes
			}
		}
	}
	return size
}

// PublishFloatArchive merges a contiguous range of sealed generations. The
// caller owns their lifetime through publication. Each output is confined to
// a TSDB block range.
func PublishFloatArchive(ctx context.Context, dir string, id v2part.PartID, first, last uint64, seals []FloatSeal, indexed bool, onStage func(string)) (FloatSeal, bool, error) {
	return PublishFloatArchiveInputs(ctx, dir, id, first, last, floatArchiveInputs(seals), indexed, onStage)
}

// PublishVerifiedFloatArchive records an exact encoded-row readback and the
// input seal boundaries and pins in the committed local archive manifest.
func PublishVerifiedFloatArchive(ctx context.Context, dir string, id v2part.PartID, first, last uint64, seals []FloatSeal, sealEnds []uint64, indexed bool, onStage func(string)) (FloatSeal, bool, error) {
	verified := &verifiedFloatArchive{Version: 1, SealEnds: sealEnds, SealPins: make([]v2part.Digest, len(seals))}
	for i, seal := range seals {
		pin := seal.ManifestDigest()
		if pin == (v2part.Digest{}) {
			// A caller may build an empty archive from virtual inputs.
			// Such an archive cannot carry a canonical source pin.
			verified.SealPins = nil
			break
		}
		verified.SealPins[i] = pin
	}
	if len(seals) != len(sealEnds) || !verified.valid(first, last) {
		return FloatSeal{}, false, errors.New("invalid Prometheus archive inputs")
	}
	next := first
	for i, seal := range seals {
		if !seal.ExpiredParts().Empty() {
			return FloatSeal{}, false, errors.New("cannot verify a Prometheus archive with expired input parts")
		}
		end := sealEnds[i]
		want := v2part.Provenance{Incarnation: id, Stream: floatIntakeStream, MinOrder: next, MaxOrder: end, Seq: end}
		for _, block := range seal.blocks {
			if block.parts[0].desc.Source != want {
				return FloatSeal{}, false, errors.New("cannot verify a Prometheus archive with discontinuous input seals")
			}
		}
		next = end + 1
	}
	return publishFloatArchive(ctx, dir, id, first, last, floatArchiveInputs(seals), indexed, floatArchivePartBytes, onStage, verified)
}

func floatArchiveInputs(seals []FloatSeal) []FloatArchiveInput {
	inputs := make([]FloatArchiveInput, len(seals))
	for i, seal := range seals {
		for _, block := range seal.blocks {
			for j := range block.parts {
				p := &block.parts[j]
				input := archiveInputPart{desc: &p.desc, resident: p, late: p.late}
				if p.floatLazy != nil {
					// Keep query initialization independent of compaction.
					input.dir = p.floatLazy.dir
					input.resident = nil
				}
				inputs[i].parts = append(inputs[i].parts, input)
			}
		}
	}
	return inputs
}

// PublishFloatArchiveInputs compacts generations opened for merging without
// populating their query indexes.
func PublishFloatArchiveInputs(ctx context.Context, dir string, id v2part.PartID, first, last uint64, inputs []FloatArchiveInput, indexed bool, onStage func(string)) (FloatSeal, bool, error) {
	return publishFloatArchive(ctx, dir, id, first, last, inputs, indexed, floatArchivePartBytes, onStage, nil)
}

func publishFloatArchive(ctx context.Context, dir string, id v2part.PartID, first, last uint64, inputs []FloatArchiveInput, indexed bool, partBytes uint64, onStage func(string), verified *verifiedFloatArchive) (FloatSeal, bool, error) {
	return publishFloatGeneration(ctx, dir, id, first, last, floatArchiveStream, func(root *os.Root, m *floatSealManifest, result *FloatSeal) error {
		tenants := make(map[string][]archiveInputPart)
		for _, seal := range inputs {
			for _, part := range seal.parts {
				tenant := part.desc.Tenant
				tenants[tenant] = append(tenants[tenant], part)
			}
		}
		for _, tenant := range slices.Sorted(maps.Keys(tenants)) {
			parts := tenants[tenant]
			for start, pending := int64(math.MinInt64), true; pending; {
				start, pending = nextArchiveBlock(parts, start)
				if !pending {
					break
				}
				if archiveStorageBounds(start) == (sourceBounds{}) || start == math.MinInt64 {
					return errors.New("Prometheus archive timestamp outside whole-block range")
				}
				for _, late := range [...]bool{false, true} {
					if err := mergeArchiveBlock(ctx, root, m, result, tenant, start, parts, indexed, archiveBlockRef{OutOfOrder: late}, partBytes, verified != nil, false); err != nil {
						return fmt.Errorf("merge Prometheus archive block %d: %w", start, err)
					}
				}
				start += ownerChunkRange
			}
		}
		m.VerifiedArchive = verified
		return nil
	}, onStage)
}

// A gap between seals need not be scanned.
func nextArchiveBlock(parts []archiveInputPart, from int64) (int64, bool) {
	start := int64(math.MaxInt64)
	for _, p := range parts {
		if p.desc.MaxMS >= from {
			start = min(start, ownerChunkRangeStart(max(p.desc.MinMS, from)))
		}
	}
	return start, start != math.MaxInt64
}

func mergeArchiveBlock(ctx context.Context, root *os.Root, m *floatSealManifest, result *FloatSeal, tenant string, start int64, parts []archiveInputPart, indexed bool, ref archiveBlockRef, partBytes uint64, verify, compact bool) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	window := sourceWindow{start: start, end: start + ownerChunkRange - 1}
	late := ref.OutOfOrder
	scan := window
	if compact {
		// Check every source row against its descriptor, even if an
		// inconsistent row would otherwise fall outside the logical block.
		scan = sourceWindow{start: math.MinInt64, end: math.MaxInt64}
	}
	cursors := make([]archiveRowCursor, 0, len(parts))
	haveSamples := false
	for i := range parts {
		p := &parts[i]
		overlaps := window.overlaps(p.desc.MinMS, p.desc.MaxMS)
		if !late && overlaps || late && p.hasLate() {
			haveSamples = haveSamples || overlaps
			cursors = append(cursors, archiveRowCursor{input: p, order: i, late: late})
		}
	}
	if !haveSamples {
		return nil
	}
	queue := make(archiveRowHeap, 0, len(cursors))
	for i := range cursors {
		cur := &cursors[i]
		defer func() { err = errors.Join(err, cur.close()) }()
		if err := cur.open(ctx); err != nil {
			return err
		}
		if ok, err := cur.advance(ctx, scan); err != nil {
			return err
		} else if ok {
			queue = append(queue, cur)
		}
	}
	heap.Init(&queue)
	var key labels.Labels
	var points, merged []sample
	var lateOrder []int64
	var equal []*archiveRowCursor
	var rows []storage.Series
	var wireLabels []prom.Label
	var readback archiveRowVerification
	var compactRow compactArchiveRow
	// Fill the next row before the writer starts a part. Runs whose chunk
	// bounds straddle the block may contain no samples inside it.
	next := func() error {
		clear(points)
		points = nil
		clear(wireLabels)
		wireLabels = wireLabels[:0]
		// The emitted group's labels can borrow cursor scratch until the
		// writer has consumed them, including across a part boundary.
		for {
			key = labels.EmptyLabels()
			clear(rows)
			rows = rows[:0]
			for _, cur := range equal {
				ok, err := cur.advance(ctx, scan)
				if err != nil {
					return err
				}
				if ok {
					heap.Push(&queue, cur)
				}
			}
			equal = equal[:0]
			if len(queue) == 0 {
				return nil
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			key = queue[0].key
			lateOrder = lateOrder[:0]
			for len(queue) != 0 && labels.Equal(queue[0].key, key) {
				cur := heap.Pop(&queue).(*archiveRowCursor)
				equal = append(equal, cur)
				if late {
					for stamp := range cur.stamps.Timestamps() {
						lateOrder = append(lateOrder, stamp)
					}
				}
				if compact {
					continue
				}
				row, err := cur.read(ctx, window)
				if err != nil {
					return err
				}
				if row != nil {
					rows = append(rows, row)
				}
			}
			if compact {
				var err error
				points, err = compactRow.read(ctx, equal)
				return err
			}
			switch len(rows) {
			case 0:
			case 1:
				points = rows[0].(*historicalSeries).points
			default:
				clear(merged)
				var err error
				merged, err = appendHistoricalSamples(ctx, merged[:0], rows, nil)
				if err != nil {
					return err
				}
				points = merged
			}
			if len(points) != 0 {
				return nil
			}
		}
	}
	if err := next(); err != nil {
		return err
	}
	for len(points) != 0 {
		d := partDescriptor{
			Version: compactSourceVersion, TimeUnit: "ms", Tenant: tenant, Group: intakeGroup,
			Source: m.Source, SourceBounds: archiveStorageBounds(start),
		}
		budget := partBytes - descriptorReserve(d)
		if err := root.Mkdir("part", 0700); err != nil {
			return err
		}
		part, err := root.OpenRoot("part")
		if err != nil {
			return err
		}
		_, digest, _, _, err := buildSourcePart(part, d, partBytes, func(b *partBuilder, estimate func() uint64) (int, error) {
			var n int
			for len(points) != 0 {
				src := compactRow.run
				if !compact {
					var err error
					src, err = archiveSourceRun(ctx, points, 0, lateOrder)
					if err != nil {
						return n, err
					}
				}
				src.ref = storage.SeriesRef(n + 1)
				if ref.Reassembled {
					src.ref = storage.SeriesRef(compactRow.sourceRows)
				}
				wireLabels = wireLabels[:0]
				key.Range(func(l labels.Label) { wireLabels = append(wireLabels, prom.Label{Name: l.Name, Value: l.Value}) })
				if err := b.prepareSourceRow(wireLabels, src); err != nil {
					return n, err
				}
				if n != 0 && estimate() > budget {
					return n, errPartFull
				}
				if verify {
					if err := readback.check(ctx, b, key, src, points); err != nil {
						return n, err
					}
				}
				if err := b.writeSourceRow(src, points); err != nil {
					return n, err
				}
				n++
				if err := next(); err != nil {
					return n, err
				}
			}
			return n, nil
		})
		if err == nil {
			err = syncDirectory(part)
		}
		if err == nil {
			var opened sealedPart
			opened, err = openFloatPart(ctx, part, digest, m.Source, indexed, nil)
			if err == nil {
				block := floatReadBlock(tenant, opened.desc.SourceBounds, opened)
				if err = block.setArchiveBlock(ref); err == nil {
					result.blocks = append(result.blocks, block)
				} else {
					err = errors.Join(err, block.close())
				}
			}
		}
		if err := errors.Join(err, part.Close()); err != nil {
			return err
		}
		name := hex.EncodeToString(digest[:])
		if err := root.Rename("part", name); err != nil {
			return err
		}
		m.Parts = append(m.Parts, name)
		if m.ArchiveBlocks == nil {
			m.ArchiveBlocks = make(map[string]archiveBlockRef)
		}
		m.ArchiveBlocks[name] = ref
	}
	return nil
}

func archiveSourceRun(ctx context.Context, points []sample, ref storage.SeriesRef, lateOrder []int64) (sourceRun, error) {
	out := sourceRun{ref: ref}
	if len(lateOrder) != 0 {
		return archiveLateSourceRun(ctx, points, ref, lateOrder)
	}
	_, err := visitOwnerInOrderChunks(ctx, points, func(meta chunks.Meta) bool {
		meta.Ref = chunks.ChunkRef(len(out.chunks) + 1)
		out.chunks = append(out.chunks, sourceChunk{Meta: meta})
		return false
	})
	return out, err
}

// Flush the admission batches in timestamp order within each batch. When
// their chunk bounds overlap, use the shared TSDB chunk compaction.
func archiveLateSourceRun(ctx context.Context, points []sample, ref storage.SeriesRef, order []int64) (sourceRun, error) {
	var batches []storage.ChunkSeries
	var scratch [ownerLateChunkSamples]sample
	for stamps := range slices.Chunk(order, ownerLateChunkSamples) {
		if err := ctx.Err(); err != nil {
			return sourceRun{}, err
		}
		group := scratch[:0]
		for _, t := range stamps {
			i := sort.Search(len(points), func(i int) bool { return points[i].Timestamp >= t })
			if i < len(points) && points[i].Timestamp == t {
				group = append(group, points[i])
			}
		}
		if len(group) == 0 {
			continue
		}
		slices.SortFunc(group, compareTypedTime)
		run, err := typedSourceRun(compactIntakeTyped(group), ref)
		if err != nil {
			return sourceRun{}, err
		}
		metas := make([]chunks.Meta, len(run.chunks))
		for i, chunk := range run.chunks {
			metas[i] = chunk.Meta
		}
		batches = append(batches, &storage.ChunkSeriesEntry{
			Lset:            labels.EmptyLabels(),
			ChunkIteratorFn: func(chunks.Iterator) chunks.Iterator { return storage.NewListChunkSeriesIterator(metas...) },
		})
	}
	if len(batches) == 0 {
		return sourceRun{}, errors.New("missing archive late samples")
	}
	matches := storage.NewCompactingChunkSeriesMerger(storage.ChainedSeriesMerge)(batches...)
	it := matches.Iterator(nil)
	out := sourceRun{ref: ref}
	for it.Next() {
		meta := it.At()
		meta.Ref = chunks.ChunkRef(len(out.chunks) + 1)
		out.chunks = append(out.chunks, sourceChunk{Meta: meta})
	}
	return out, it.Err()
}

type archiveRowCursor struct {
	input   *archiveInputPart
	data    partFrameCursor
	disk    *archiveDiskRows
	source  sourceChunkReader
	raw     bytes.Buffer
	run     sourceRun
	decoder sampleDecoder
	labels  labels.ScratchBuilder
	key     labels.Labels
	row     run
	stamps  prom.LateSamples
	next    int
	order   int
	late    bool
}

func (c *archiveRowCursor) open(ctx context.Context) (err error) {
	if c.input.resident != nil {
		c.data = partFrameCursor{ctx: ctx, part: c.input.resident}
		return nil
	}
	c.disk, err = openArchiveDiskRows(ctx, c.input)
	return err
}

func (c *archiveRowCursor) close() error {
	if c.disk != nil {
		disk := c.disk
		c.disk = nil
		return disk.close()
	}
	c.data.close()
	return nil
}

func (c *archiveRowCursor) advance(ctx context.Context, window sourceWindow) (bool, error) {
	c.key, c.stamps = labels.EmptyLabels(), prom.LateSamples{}
	for uint64(c.next) < c.input.desc.SourceRows {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		i := c.next
		c.next++
		stamps := c.input.late[i]
		var key labels.Labels
		var row run
		if c.disk != nil {
			var err error
			key, row, err = c.disk.next(i)
			if err != nil {
				return false, err
			}
			if c.disk.late != nil {
				stamps, err = c.disk.late.at(i)
				if err != nil {
					return false, err
				}
			}
		} else {
			row = c.data.part.runAt(i)
		}
		if (c.late && !stamps.Empty()) || (!c.late && window.overlaps(row.MinMS, row.MaxMS)) {
			if c.disk == nil {
				key = c.data.part.labelsAt(i, &c.labels)
			}
			c.key, c.row, c.stamps = key, row, stamps
			return true, nil
		}
	}
	if c.disk != nil {
		return false, errors.Join(c.disk.finish(ctx), c.close())
	}
	return false, nil
}

func (c *archiveRowCursor) read(ctx context.Context, window sourceWindow) (*historicalSeries, error) {
	if !window.overlaps(c.row.MinMS, c.row.MaxMS) {
		return nil, nil
	}
	if err := c.readRun(ctx); err != nil {
		return nil, err
	}
	points, err := c.decoder.decode(ctx, c.run)
	if err != nil {
		return nil, err
	}
	points = window.samples(points)
	stamps := c.stamps
	if !stamps.Empty() {
		var maskScratch [4]uint64
		mask := ownerLateMask(maskScratch[:], len(points))
		for t := range stamps.Timestamps() {
			if window.overlaps(t, t) {
				at := sort.Search(len(points), func(i int) bool { return points[i].Timestamp >= t })
				markOwnerLate(mask, points, at, t)
			}
		}
		n := 0
		for i, point := range points {
			if ownerLateAt(mask, i) == c.late {
				points[n] = point
				n++
			}
		}
		points = points[:n]
	}
	if len(points) == 0 {
		return nil, nil
	}
	return newHistoricalSeries(c.key, points, c.run.chunks), nil
}

func (c *archiveRowCursor) readRun(ctx context.Context) error {
	if c.disk != nil {
		return c.disk.read(ctx, c.row, &c.run)
	}
	return readSealedSourceRun(&c.data, c.row, &c.raw, &c.source, &c.run, true, nil)
}

type archiveRowHeap []*archiveRowCursor

func (h archiveRowHeap) Len() int      { return len(h) }
func (h archiveRowHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h archiveRowHeap) Less(i, j int) bool {
	return cmp.Or(labels.Compare(h[i].key, h[j].key), cmp.Compare(h[i].order, h[j].order)) < 0
}
func (h *archiveRowHeap) Push(x any) { *h = append(*h, x.(*archiveRowCursor)) }
func (h *archiveRowHeap) Pop() any {
	last := len(*h) - 1
	x := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return x
}
