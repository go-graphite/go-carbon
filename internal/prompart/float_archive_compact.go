package prompart

import (
	"context"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

// FloatArchiveCompactionRefusal reports that the original generations must
// remain in use. A refusal never leaves a partially written replacement.
type FloatArchiveCompactionRefusal string

func (r FloatArchiveCompactionRefusal) Error() string {
	return "Prometheus archive compaction refused: " + string(r)
}

const (
	floatArchiveCompactFanIn = 128
	floatArchiveCompactBytes = 2 << 30
)

// FloatArchiveCompaction holds an adjacent span in one closed, aligned
// initial TSDB block. Hold the source inventory and files until Write returns.
type FloatArchiveCompaction struct {
	source   v2part.Provenance
	start    int64
	groups   map[string][]archiveInputPart
	children []CompactArchiveIdentity
}

// PlanFloatArchiveCompaction chooses the first eligible span in journal
// order from the owner's pinned archive and seal inventories. The caller
// must establish that any unsealed head is above closedBefore.
func PlanFloatArchiveCompaction(archives, writable []FloatArchiveInput, closedBefore int64) (FloatArchiveCompaction, error) {
	return planFloatArchiveCompaction(archives, writable, closedBefore, nil)
}

// PlanFloatArchiveReplacement also checks the live reader and each tenant's
// admission floor before choosing a span.
func (r *Reader) PlanFloatArchiveReplacement(archives []FloatArchiveInput, floor func(string) int64) (FloatArchiveCompaction, error) {
	return planFloatArchiveCompaction(archives, nil, math.MaxInt64, func(plan FloatArchiveCompaction) bool {
		release, ok := r.PinClosedFloatArchiveSpan(plan, floor)
		if ok {
			release()
		}
		return ok
	})
}

func planFloatArchiveCompaction(archives, writable []FloatArchiveInput, closedBefore int64, closed func(FloatArchiveCompaction) bool) (FloatArchiveCompaction, error) {
	var refusal error = FloatArchiveCompactionRefusal("no adjacent generations in one logical block")
	for first := 0; first+1 < len(archives); {
		last := first + 1
		if parts := archives[first].parts; len(parts) != 0 {
			start := ownerChunkRangeStart(parts[0].desc.MinMS)
			for last < len(archives) && len(archives[last].parts) != 0 &&
				ownerChunkRangeStart(archives[last].parts[0].desc.MinMS) == start {
				last++
			}
			if last-first > 1 {
				plan, err := planFloatArchiveSpan(archives[first:last], start, closedBefore,
					archives[:first], archives[last:], writable)
				if err == nil {
					if closed == nil || closed(plan) {
						return plan, nil
					}
					err = FloatArchiveCompactionRefusal("archive span is still writable")
				}
				refusal = err
			}
		}
		first = last
	}
	return FloatArchiveCompaction{}, refusal
}

func planFloatArchiveSpan(children []FloatArchiveInput, start, closedBefore int64, outside ...[]FloatArchiveInput) (FloatArchiveCompaction, error) {
	refuse := func(reason string) (FloatArchiveCompaction, error) {
		return FloatArchiveCompaction{}, FloatArchiveCompactionRefusal(reason)
	}
	first := children[0].source
	plan := FloatArchiveCompaction{source: first, start: start, groups: make(map[string][]archiveInputPart)}
	var partCount int
	var size uint64
	var maxTime int64
	for i, child := range children {
		src := child.source
		if src.Stream != floatArchiveStream || src.Incarnation != first.Incarnation ||
			src.MinOrder == 0 || src.MaxOrder < src.MinOrder || src.Seq != src.MaxOrder ||
			i != 0 && src.MinOrder-1 != plan.source.MaxOrder {
			return refuse("journal coverage is discontinuous")
		}
		if child.expired || len(child.parts) == 0 {
			return refuse("empty or expired generation")
		}
		var childMax int64
		for j, part := range child.parts {
			if part.archive == nil || part.archive.OutOfOrder || part.hasLate() {
				return refuse("unknown logical layout or late data")
			}
			d := part.desc
			start := ownerChunkRangeStart(d.MinMS)
			end := ownerChunkRangeEnd(d.MinMS)
			if start != plan.start || d.MaxMS > end || end >= closedBefore {
				return refuse("generation is outside one closed two-hour block")
			}
			if i > 0 && d.MinMS <= maxTime {
				return refuse("overlapping or unordered generation timestamps")
			}
			if j == 0 || d.MaxMS > childMax {
				childMax = d.MaxMS
			}
			partCount++
			for _, file := range d.Files {
				if file.Bytes > floatArchiveCompactBytes-size {
					return refuse("encoded input exceeds byte budget")
				}
				size += file.Bytes
			}
			if partCount > floatArchiveCompactFanIn {
				return refuse("input exceeds part fan-in")
			}
			plan.groups[d.Tenant] = append(plan.groups[d.Tenant], part)
		}
		plan.children = append(plan.children, CompactArchiveIdentity{src.MinOrder, src.MaxOrder, child.catalogManifest})
		plan.source.MaxOrder, plan.source.Seq = src.MaxOrder, src.Seq
		maxTime = childMax
	}
	window := sourceWindow{start: plan.start, end: ownerChunkRangeEnd(plan.start)}
	for _, inputs := range outside {
		for _, input := range inputs {
			if input.source.MinOrder == 0 || input.source.Incarnation != first.Incarnation ||
				input.source.MinOrder <= plan.source.MaxOrder && input.source.MaxOrder >= plan.source.MinOrder {
				return refuse("outside inventory has unknown or overlapping journal coverage")
			}
			for _, part := range input.parts {
				if len(plan.groups[part.desc.Tenant]) == 0 {
					continue
				}
				bounds := part.desc.SourceBounds
				if part.archive != nil {
					bounds = sourceBounds{ownerChunkRangeStart(part.desc.MinMS), ownerChunkRangeEnd(part.desc.MinMS) + 1}
				}
				if window.overlaps(bounds.MinTime, bounds.MaxTime-1) {
					return refuse("unselected or writable data in the logical block")
				}
			}
		}
	}
	return plan, nil
}

// Ordinals returns the inclusive journal range covered by the replacement.
func (p FloatArchiveCompaction) Ordinals() (first, last uint64) {
	return p.source.MinOrder, p.source.MaxOrder
}

// Children returns the exact archived generations in replacement order.
func (p FloatArchiveCompaction) Children() []CompactArchiveIdentity { return slices.Clone(p.children) }

// Write streams and verifies the replacement in a new local generation
// directory. Its manifest covers the same inclusive journal ordinals as the
// children. The committed flag has the same contract as PublishFloatArchive.
func (p FloatArchiveCompaction) Write(ctx context.Context, dir string, indexed bool) (FloatSeal, bool, error) {
	if len(p.groups) == 0 {
		return FloatSeal{}, false, FloatArchiveCompactionRefusal("empty plan")
	}
	src := p.source
	return publishFloatGeneration(ctx, dir, src.Incarnation, src.MinOrder, src.MaxOrder, floatArchiveStream, func(root *os.Root, m *floatSealManifest, result *FloatSeal) error {
		for _, tenant := range slices.Sorted(maps.Keys(p.groups)) {
			parts := p.groups[tenant]
			if parts[0].desc.Source.Seq != parts[len(parts)-1].desc.Source.Seq {
				if err := mergeArchiveBlock(ctx, root, m, result, tenant, p.start, parts, indexed,
					archiveBlockRef{Reassembled: true}, floatArchivePartBytes, true, true); err != nil {
					return err
				}
				continue
			}
			// A tenant present in just one generation already has complete
			// chunks and established shard order.
			for i, part := range parts {
				if err := mergeArchiveBlock(ctx, root, m, result, tenant, p.start, parts[i:i+1], indexed,
					*part.archive, floatArchivePartBytes, true, true); err != nil {
					return err
				}
			}
		}
		return nil
	}, nil)
}

type compactArchiveRow struct {
	run        sourceRun
	points     []sample
	sourceRows uint64
}

func (r *compactArchiveRow) read(ctx context.Context, cursors []*archiveRowCursor) ([]sample, error) {
	r.points = r.points[:0]
	r.sourceRows = 0
	for i, cur := range cursors {
		d := cur.input.desc
		if cur.row.MinMS < d.MinMS || cur.row.MaxMS > d.MaxMS ||
			i > 0 && (cursors[i-1].input.desc.Source.Seq == d.Source.Seq ||
				cur.row.MinMS <= r.points[len(r.points)-1].Timestamp) {
			return nil, FloatArchiveCompactionRefusal("overlapping row or repeated series in one generation")
		}
		if err := cur.readRun(ctx); err != nil {
			return nil, err
		}
		rows := uint64(1)
		if cur.input.archive.Reassembled {
			rows = uint64(cur.run.ref)
		}
		if rows == 0 || rows > math.MaxInt64-r.sourceRows {
			return nil, FloatArchiveCompactionRefusal("invalid source row count")
		}
		r.sourceRows += rows
		if len(cur.run.deleted) != 0 {
			return nil, FloatArchiveCompactionRefusal("tombstones")
		}
		for _, chunk := range cur.run.chunks {
			if chunk.Chunk.Encoding() != chunkenc.EncXOR {
				return nil, FloatArchiveCompactionRefusal("non-float chunk")
			}
		}
		points, err := cur.decoder.decode(ctx, cur.run)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", FloatArchiveCompactionRefusal("invalid sample stream"), err)
		}
		if len(cursors) == 1 {
			r.run = cur.run
			return points, nil
		}
		r.points = append(r.points, points...)
	}
	var err error
	r.run, err = archiveSourceRun(ctx, r.points, 0, nil)
	return r.points, err
}
