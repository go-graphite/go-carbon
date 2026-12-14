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

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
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

// PublishFloatArchive merges a contiguous range of sealed generations. The
// caller owns their lifetime through publication. Each output is confined to
// a UTC day; only the current row of each input is decoded at a time.
func PublishFloatArchive(ctx context.Context, dir string, id v2part.PartID, first, last uint64, seals []FloatSeal, indexed bool, onStage func(string)) (FloatSeal, bool, error) {
	return publishFloatGeneration(ctx, dir, id, first, last, floatArchiveStream, func(root *os.Root, m *floatSealManifest, result *FloatSeal) error {
		tenants := make(map[string][]sealedPart)
		for _, seal := range seals {
			for _, block := range seal.blocks {
				tenant := block.manifest.Tenant
				tenants[tenant] = append(tenants[tenant], block.parts...)
			}
		}
		for _, tenant := range slices.Sorted(maps.Keys(tenants)) {
			parts := tenants[tenant]
			for i := range parts {
				p := &parts[i]
				if p.floatLazy != nil {
					opened, err := p.floatLazy.open(ctx, p.desc)
					if err != nil {
						return err
					}
					*p = *opened
				}
			}
			for day, pending := int64(math.MinInt64), true; pending; {
				day, pending = nextArchiveDay(parts, day)
				if !pending {
					break
				}
				if err := mergeArchiveDay(ctx, root, m, result, tenant, day, parts, indexed); err != nil {
					return fmt.Errorf("merge Prometheus archive day %d: %w", day, err)
				}
				day += dayMS
			}
		}
		return nil
	}, onStage)
}

// A gap between seals need not be scanned. Floor negative timestamps to a
// UTC day as well. The writer validates the resulting whole-day bounds.
func nextArchiveDay(parts []sealedPart, from int64) (int64, bool) {
	day := int64(math.MaxInt64)
	for _, p := range parts {
		if p.desc.MaxMS < from {
			continue
		}
		t := max(p.desc.MinMS, from)
		truncated := t - t%dayMS
		if t < truncated && truncated >= math.MinInt64+dayMS {
			truncated -= dayMS
		} else if t < truncated {
			truncated = math.MinInt64
		}
		day = min(day, truncated)
	}
	return day, day != math.MaxInt64
}

func mergeArchiveDay(ctx context.Context, root *os.Root, m *floatSealManifest, result *FloatSeal, tenant string, day int64, parts []sealedPart, indexed bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if day > math.MaxInt64-dayMS || day == math.MinInt64 {
		return errors.New("Prometheus archive timestamp outside whole-day range")
	}
	window := sourceWindow{start: day, end: day + dayMS - 1}
	cursors := make([]archiveRowCursor, 0, len(parts))
	for i := range parts {
		p := &parts[i]
		if window.overlaps(p.desc.MinMS, p.desc.MaxMS) {
			cursors = append(cursors, archiveRowCursor{data: partFrameCursor{ctx: ctx, part: p}, order: i, labels: labels.NewScratchBuilder(16)})
		}
	}
	queue := make(archiveRowHeap, 0, len(cursors))
	for i := range cursors {
		cur := &cursors[i]
		defer cur.data.close()
		if cur.advance(window) {
			queue = append(queue, cur)
		}
	}
	heap.Init(&queue)
	var key labels.Labels
	var points, merged []sample
	var equal []*archiveRowCursor
	var rows []storage.Series
	var wireLabels []prom.Label
	// Fill the next row before the writer starts a part. Runs whose chunk
	// bounds straddle the day may contain no samples inside it.
	next := func() error {
		clear(points)
		points = nil
		for len(queue) != 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			key = queue[0].key
			equal, rows = equal[:0], rows[:0]
			for len(queue) != 0 && labels.Equal(queue[0].key, key) {
				cur := heap.Pop(&queue).(*archiveRowCursor)
				equal = append(equal, cur)
				row, err := cur.read(ctx, window)
				if err != nil {
					return err
				}
				if row != nil {
					rows = append(rows, row)
				}
			}
			switch len(rows) {
			case 0:
			case 1:
				points = rows[0].(*historicalSeries).points
			default:
				clear(merged)
				var err error
				merged, err = appendHistoricalSamples(ctx, merged[:0], rows)
				if err != nil {
					return err
				}
				points = merged
			}
			for _, cur := range equal {
				if cur.advance(window) {
					heap.Push(&queue, cur)
				}
			}
			if len(points) != 0 {
				return nil
			}
		}
		return nil
	}
	if err := next(); err != nil {
		return err
	}
	for len(points) != 0 {
		d := partDescriptor{
			Version: compactSourceVersion, TimeUnit: "ms", Tenant: tenant, Group: intakeGroup,
			Source: m.Source, SourceBounds: sourceBounds{MinTime: day, MaxTime: day + dayMS},
		}
		budget := floatArchivePartBytes - descriptorReserve(d)
		if err := root.Mkdir("part", 0700); err != nil {
			return err
		}
		part, err := root.OpenRoot("part")
		if err != nil {
			return err
		}
		_, digest, _, _, err := buildSourcePart(part, d, floatArchivePartBytes, func(b *partBuilder, estimate func() uint64) (int, error) {
			var n int
			for len(points) != 0 {
				src, err := typedSourceRun(points, storage.SeriesRef(n+1))
				if err != nil {
					return n, err
				}
				wireLabels = wireLabels[:0]
				key.Range(func(l labels.Label) { wireLabels = append(wireLabels, prom.Label{Name: l.Name, Value: l.Value}) })
				if err := b.prepareSourceRow(wireLabels, src); err != nil {
					return n, err
				}
				if n != 0 && estimate() > budget {
					return n, errPartFull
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
				result.blocks = append(result.blocks, floatReadBlock(tenant, opened.desc.SourceBounds, opened))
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
	}
	return nil
}

type archiveRowCursor struct {
	data    partFrameCursor
	source  sourceChunkReader
	raw     bytes.Buffer
	run     sourceRun
	decoder sampleDecoder
	labels  labels.ScratchBuilder
	key     labels.Labels
	row     run
	next    int
	order   int
}

func (c *archiveRowCursor) advance(window sourceWindow) bool {
	part := c.data.part
	for c.next < part.rowCount() {
		i := c.next
		c.next++
		row := part.runAt(i)
		if window.overlaps(row.MinMS, row.MaxMS) {
			c.key, c.row = part.labelsAt(i, &c.labels), row
			return true
		}
	}
	return false
}

func (c *archiveRowCursor) read(ctx context.Context, window sourceWindow) (*historicalSeries, error) {
	if err := readSealedSourceRun(&c.data, c.row, &c.raw, &c.source, &c.run, true, nil); err != nil {
		return nil, err
	}
	points, err := c.decoder.decode(ctx, c.run)
	if err != nil {
		return nil, err
	}
	points = window.samples(points)
	if len(points) == 0 {
		return nil, nil
	}
	return newHistoricalSeries(c.key, points, c.run.chunks), nil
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
