package prompart

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sort"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

const floatPartChunkRows = 128

// NewFloatReader creates the reader for a local writable owner. A mutable
// inventory cannot supply the sealed reader's immutable cache versions.
func NewFloatReader(options ReaderOptions) *Reader {
	reader := newReader(options)
	reader.floatOwner = true
	// Reserve part of the existing postings budget for cross-seal selectors.
	if budget := min(options.PostingsCacheBytes/4, 8<<20); budget > cacheEntryOverhead {
		reader.activePostings.budget = budget
		reader.caches.postings.budget -= budget
	}
	if options.CacheShards >= 2 && reader.caches != nil {
		reader.caches.shardLocal(options.CacheShards)
	}
	if options.PostingsCacheBytes > 0 {
		reader.caches.matchers.budget = options.MatcherCacheBytes()
	}
	return reader
}

type floatBlock struct {
	tenant string
	part   sealedPart
}

// scalarHeadRows sorts the final key and sample slices together.
type scalarHeadRows struct {
	keys []labels.Labels
	data [][]points.Point
}

func (r scalarHeadRows) Len() int           { return len(r.keys) }
func (r scalarHeadRows) Less(i, j int) bool { return labels.Compare(r.keys[i], r.keys[j]) < 0 }
func (r scalarHeadRows) Swap(i, j int) {
	r.keys[i], r.keys[j] = r.keys[j], r.keys[i]
	r.data[i], r.data[j] = r.data[j], r.data[i]
}

type floatRow struct {
	key   labels.Labels
	data  []points.Point
	typed []sample
	late  prom.LateSamples
}

// FloatHead is an immutable view of one or more already admitted requests.
type FloatHead struct {
	blocks      []floatBlock
	labelBounds map[string]sourceBounds
}

// PrepareFloatHead coalesces disjoint timestamp runs of the same series. Data
// slices with a single run may be borrowed for the lifetime of the view.
func PrepareFloatHead(batches map[string][]prom.WriteSeries) (FloatHead, int, error) {
	return prepareFloatHead(batches, false)
}

// PrepareArchiveFloatHead reduces repeated timestamps within a newly
// admitted batch or seal using the same rule as the read-side merge.
func PrepareArchiveFloatHead(batches map[string][]prom.WriteSeries) (FloatHead, int, error) {
	return prepareFloatHead(batches, true)
}

func prepareFloatHead(batches map[string][]prom.WriteSeries, overlaps bool) (FloatHead, int, error) {
	out := FloatHead{blocks: make([]floatBlock, 0, len(batches))}
	for _, tenant := range slices.Sorted(maps.Keys(batches)) {
		batch := batches[tenant]
		if len(batch) == 0 {
			continue
		}
		type scalarRun struct {
			data []points.Point
			key  prom.WriteLabels
		}
		byName := make(map[string]scalarRun, len(batch))
		var typed map[string][]sample
		var late map[string]prom.LateSamples
		for _, series := range batch {
			if !series.Late.Empty() {
				if late == nil {
					late = make(map[string]prom.LateSamples)
				}
				timestamps := late[series.Name]
				timestamps.Extend(series.Late)
				late[series.Name] = timestamps
			}
			if len(series.Samples) != 0 {
				if typed == nil {
					typed = make(map[string][]sample)
				}
				typed[series.Name] = append(typed[series.Name], series.Samples...)
				continue
			}
			if run, ok := byName[series.Name]; ok {
				run.data = append(run.data, series.Data...)
				if run.key.IsEmpty() {
					run.key = series.HeadLabels
				}
				byName[series.Name] = run
			} else {
				// The first run is borrowed. A second run allocates owned
				// storage, which further appends can grow in place.
				byName[series.Name] = scalarRun{data: series.Data[:len(series.Data):len(series.Data)], key: series.HeadLabels}
			}
		}
		for name := range typed {
			for _, point := range byName[name].data {
				typed[name] = append(typed[name], sample{Timestamp: point.Timestamp, Value: point.Value})
			}
			delete(byName, name)
		}
		var rows []floatRow
		var part sealedPart
		scalar := len(typed) == 0 && len(late) == 0
		if scalar {
			part = newFloatHeadPart(len(byName))
		} else {
			rows = make([]floatRow, 0, len(byName)+len(typed))
		}
		builder := labels.NewScratchBuilder(16)
		var ls []prom.Label
		key := func(name string) (labels.Labels, int, error) {
			org, parsed, err := prom.ParseInto(name, ls[:0])
			if err != nil || org != tenant {
				return labels.EmptyLabels(), 0, fmt.Errorf("invalid canonical series for tenant %q", tenant)
			}
			ls = parsed
			builder.Reset()
			for _, label := range ls {
				builder.Add(label.Name, label.Value)
			}
			return builder.Labels(), len(ls), nil
		}
		var labelCount uint64
		counted, compacted := true, false
		for name, run := range byName {
			ls, data, n := run.key.Labels, run.data, run.key.LenHint()
			if ls.IsEmpty() {
				var err error
				ls, n, err = key(name)
				if err != nil {
					return FloatHead{}, 0, err
				}
			}
			if len(data) == 0 {
				return FloatHead{}, 0, fmt.Errorf("empty scalar series for tenant %q", tenant)
			}
			if !slices.IsSortedFunc(data, comparePointTime) {
				// Only coalesced rows can be unsorted. Keep the receiver's
				// immutable data slices intact in every case.
				data = slices.Clone(data)
				if overlaps {
					slices.SortStableFunc(data, comparePointTime)
				} else {
					slices.SortFunc(data, comparePointTime)
				}
			}
			if overlaps {
				unique := compactIntakePoints(data)
				compacted = compacted || len(unique) != len(data)
				data = unique
			}
			labelCount += uint64(n)
			counted = counted && n != 0
			if scalar {
				part.keys = append(part.keys, ls)
				part.live = append(part.live, data)
			} else {
				rows = append(rows, floatRow{key: ls, data: data, late: late[name]})
			}
		}
		if scalar {
			part.headReduced = compacted
			if counted {
				part.headLabelCount = labelCount
			}
			sort.Sort(scalarHeadRows{part.keys, part.live})
			for _, data := range part.live {
				part.runs = append(part.runs, floatHeadRun(data))
			}
			out.blocks = append(out.blocks, floatBlock{tenant, part})
			continue
		}
		for name, data := range typed {
			ls, n, err := key(name)
			if err != nil {
				return FloatHead{}, 0, err
			}
			if overlaps {
				slices.SortStableFunc(data, compareTypedTime)
				data = compactIntakeTyped(data)
			} else {
				slices.SortFunc(data, compareTypedTime)
			}
			labelCount += uint64(n)
			rows = append(rows, floatRow{key: ls, typed: data, late: late[name]})
		}
		slices.SortFunc(rows, func(a, b floatRow) int { return labels.Compare(a.key, b.key) })
		part = newFloatHeadPart(len(rows))
		part.headReduced = compacted
		if counted {
			part.headLabelCount = labelCount
		}
		if len(typed) != 0 {
			part.liveTyped = make([]sourceRun, len(rows))
		}
		for i, row := range rows {
			part.keys = append(part.keys, row.key)
			if !row.late.Empty() {
				if part.late == nil {
					part.late = make(map[int]prom.LateSamples)
				}
				part.late[i] = row.late
			}
			part.live = append(part.live, row.data)
			if row.typed != nil {
				src, err := typedSourceRun(row.typed, storage.SeriesRef(i+1))
				if err != nil {
					return FloatHead{}, 0, err
				}
				part.liveTyped[i] = src
				part.runs = append(part.runs, run{MinMS: row.typed[0].Timestamp, MaxMS: row.typed[len(row.typed)-1].Timestamp})
			} else {
				part.runs = append(part.runs, floatHeadRun(row.data))
			}
		}
		out.blocks = append(out.blocks, floatBlock{tenant, part})
	}
	return out, len(out.blocks), nil
}

func newFloatHeadPart(rows int) sealedPart {
	return sealedPart{
		keys: make([]labels.Labels, 0, rows),
		runs: make([]run, 0, rows),
		live: make([][]points.Point, 0, rows),
	}
}

func floatHeadRun(data []points.Point) run {
	return run{MinMS: data[0].Timestamp, MaxMS: data[len(data)-1].Timestamp}
}

func comparePointTime(a, b points.Point) int {
	switch {
	case a.Timestamp < b.Timestamp:
		return -1
	case a.Timestamp > b.Timestamp:
		return 1
	default:
		return 0
	}
}

func (b floatBlock) bounds() sourceBounds {
	minimum, maximum := b.part.runs[0].MinMS, b.part.runs[0].MaxMS
	for _, r := range b.part.runs[1:] {
		minimum, maximum = min(minimum, r.MinMS), max(maximum, r.MaxMS)
	}
	return sourceBounds{MinTime: minimum, MaxTime: maximum + 1}
}

// AppendFloatHead publishes the durable group's rows to Select before ACK.
func (r *Reader) AppendFloatHead(head FloatHead) {
	r.blocksMu.Lock()
	defer r.blocksMu.Unlock()
	if r.blocks == nil {
		return
	}
	for _, b := range head.blocks {
		r.blocks = append(r.blocks, floatReadBlock(b.tenant, b.bounds(), b.part))
	}
}

func floatReadBlock(tenant string, bounds sourceBounds, part sealedPart) sealedBlock {
	return sealedBlock{
		manifest: importedInventory{importSpec: importSpec{Tenant: tenant, SourceBounds: bounds}},
		native:   true,
		parts:    []sealedPart{part},
	}
}

// Use the same row matcher, sample accounting and storage merge as sealed
// parts. The head supplies scalar samples directly in place of decoded runs.
func (p *sealedPart) selectFloatHead(ctx context.Context, plan selectPlan, accounting *queryAccounting, out []storage.Series) ([]storage.Series, error) {
	var scratch []sample
	consume := func(i int, _ run) error {
		key := p.keys[i]
		if p.liveTyped != nil && len(p.liveTyped[i].chunks) != 0 {
			var err error
			out, err = selectTypedHeadRow(ctx, key, p.liveTyped[i], plan, accounting, out)
			return err
		}
		var count int64
		var metadata []sourceChunk
		for data := range slices.Chunk(p.live[i], floatPartChunkRows) {
			meta := chunks.Meta{MinTime: data[0].Timestamp, MaxTime: data[len(data)-1].Timestamp}
			if !plan.window.overlaps(meta.MinTime, meta.MaxTime) {
				continue
			}
			count++
			if plan.labelsOnly {
				continue
			}
			if plan.sourceChunks || accounting.maxChunkBytes != 0 {
				chunk := chunkenc.NewXORChunk()
				app, err := chunk.Appender()
				if err != nil {
					return err
				}
				for _, pt := range data {
					app.Append(0, pt.Timestamp, pt.Value)
				}
				meta.Chunk = chunk
			}
			metadata = append(metadata, sourceChunk{Meta: meta})
		}
		if count == 0 {
			return nil
		}
		if err := accounting.addSourceRun(key, count); err != nil {
			return err
		}
		if plan.labelsOnly {
			out = append(out, &storage.SeriesEntry{Lset: key})
			return nil
		}
		if plan.sourceChunks {
			var err error
			out, err = appendSelectChunkRow(out, key, metadata, plan.window, accounting)
			return err
		}
		for _, chunk := range metadata {
			if accounting.maxChunkBytes != 0 {
				if err := accounting.addChunkBytes(chunk.Meta); err != nil {
					return err
				}
			}
		}
		data := p.live[i]
		start := sort.Search(len(data), func(k int) bool { return data[k].Timestamp >= plan.window.start })
		end := sort.Search(len(data), func(k int) bool { return data[k].Timestamp > plan.window.end })
		clipped := data[start:end]
		if plan.windows != nil {
			clipped = clipWindows(clipped, *plan.windows, floatTimestamp)
		}
		if err := accounting.addSamples(int64(len(clipped))); err != nil {
			return err
		}
		if plan.visitFloats != nil {
			if len(clipped) != 0 {
				plan.visitFloats(key, clipped)
			}
			return nil
		}
		scratch = scratch[:0]
		for _, pt := range clipped {
			scratch = append(scratch, sample{Timestamp: pt.Timestamp, Value: pt.Value})
		}
		if plan.visitSamples != nil {
			if len(scratch) != 0 && !plan.visitSamples(key, scratch) {
				return errStopSelectRows
			}
			return nil
		}
		out = append(out, newHistoricalSeries(key, scratch, metadata))
		return nil
	}
	if plan.rowBatch != nil {
		for _, row := range plan.rowBatch {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if err := consume(row.ordinal, row.run); err != nil {
				return nil, err
			}
		}
		return out, nil
	}
	err := p.visitSelectRows(ctx, plan, nil, consume)
	return out, err
}
