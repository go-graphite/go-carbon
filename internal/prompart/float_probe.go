package prompart

import (
	"bytes"
	"cmp"
	"context"
	"math"
	"os"
	"slices"
	"sort"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

// FloatProbeHit describes the sample at one of the requested timestamps.
// A histogram at that timestamp always takes precedence over a float.
type FloatProbeHit struct {
	Value     float64
	Present   bool
	Histogram bool
	complex   bool
}

// FloatProbeScratch owns the buffers of a writable owner's admission probe.
// The next probe may overwrite its results.
type FloatProbeScratch struct {
	parsed    []prom.Label
	keys      labels.ScratchBuilder
	rows      labels.ScratchBuilder
	hits      []FloatProbeHit
	points    []sample
	floats    []points.Point
	raw       []byte
	buf       bytes.Buffer
	source    sourceChunkReader
	run       sourceRun
	chunks    sourceChunkPlan
	matchers  []labels.Matcher
	selectors []*labels.Matcher
}

// ProbeFloatSamples looks up one exact series at sorted, unique timestamps.
// When skipIntake is true the owner has ruled out the canonical series in
// its journal-backed head and recent seals at these timestamps. Archived and
// uploaded blocks can still contain the samples.
func (r *Reader) ProbeFloatSamples(ctx context.Context, tenant, name string, times []int64, skipIntake bool, scratch *FloatProbeScratch) ([]FloatProbeHit, error) {
	if len(times) == 0 {
		return nil, nil
	}
	_, parsed, err := prom.ParseInto(name, scratch.parsed)
	if err != nil {
		return nil, err
	}
	scratch.parsed = parsed
	if scratch.hits == nil {
		scratch.keys = labels.NewScratchBuilder(len(parsed))
		scratch.rows = labels.NewScratchBuilder(len(parsed))
	}
	scratch.hits = slices.Grow(scratch.hits[:0], len(times))[:len(times)]
	clear(scratch.hits)
	scratch.keys.Reset()
	exact := true
	for _, label := range parsed {
		if label.Value == "" {
			// A historical equality matcher for an empty value also
			// matches a missing label. Canonical writes drop empty labels.
			exact = false
		}
		scratch.keys.Add(label.Name, label.Value)
	}
	var key labels.Labels
	scratch.keys.Overwrite(&key)
	plan := selectPlan{tenant: tenant, window: sourceWindow{times[0], times[len(times)-1]}}
	if err := validateSelect(tenant, plan.window.start, plan.window.end, nil); err != nil {
		return nil, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	view := r.snapshotBlocks()
	if view == nil {
		return nil, os.ErrClosed
	}
	blocks := view
	if skipIntake && exact && r.floatOwner {
		blocks = blocks[:r.floatArchived]
		if len(blocks) == 0 {
			return scratch.hits, ctx.Err()
		}
	}
	plan.fastRows = r.fastRows
	scratch.chunks.window = plan.window
	scratch.chunks.probeTimes = times
	defer func() {
		// The decoder's metadata may borrow from a frame or index mapping.
		scratch.chunks.probeTimes = nil
		clear(scratch.chunks.chunks)
		clear(scratch.run.chunks)
		scratch.run.deleted = nil
	}()
	for i := range blocks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		block := &blocks[i]
		if !exact || !plan.matchesBlock(*block) || !probeIntersects(times, block.manifest.SourceBounds.MinTime, block.manifest.SourceBounds.MaxTime-1) {
			continue
		}
		for j := range block.parts {
			part := &block.parts[j]
			if part.sparse != nil && plan.matchers == nil {
				plan.matchers = scratch.equalityMatchers(parsed)
				plan.postingsID = matcherKey(plan.matchers)
			}
			err := part.visitQueryParts(ctx, plan, func(view *sealedPart) error {
				row, found := scratch.findRow(view, key)
				if !found {
					return nil
				}
				bounds := view.runAt(row)
				if !probeIntersects(times, bounds.MinMS, bounds.MaxMS) {
					return nil
				}
				if view.live == nil {
					return scratch.probeSealed(ctx, view, bounds, plan, r.caches, times)
				}
				if view.liveTyped != nil && len(view.liveTyped[row].chunks) != 0 {
					for _, chunk := range view.liveTyped[row].chunks {
						scratch.markComplex(times, chunk.MinTime, chunk.MaxTime)
					}
				} else {
					scratch.probeHead(view.live[row], times)
				}
				return nil
			})
			if err != nil {
				return nil, err
			}
		}
	}
	for i, hit := range scratch.hits {
		if exact && !hit.complex {
			continue
		}
		if plan.matchers == nil {
			plan.matchers = scratch.equalityMatchers(parsed)
			plan.postingsID = matcherKey(plan.matchers)
		}
		// A tied NaN or signed zero can depend on which source enters
		// the one-timestamp Select heap first. Resolve it on the same pin.
		hit, err := r.resolveFloatProbe(ctx, view, plan, times[i], len(parsed))
		if err != nil {
			return nil, err
		}
		scratch.hits[i] = hit
	}
	return scratch.hits, nil
}

func (r *Reader) resolveFloatProbe(ctx context.Context, blocks []sealedBlock, plan selectPlan, time int64, labelCount int) (hit FloatProbeHit, err error) {
	req := prom.SelectRequest{Tenant: plan.tenant, Start: time, End: time}
	plan.window = sourceWindow{time, time}
	var accounting queryAccounting
	err = r.visitPinnedSelect(ctx, req, blocks, plan, &accounting, func(sets []storage.SeriesSet, _ selectPlan, _ *publicprom.ReadWindows) error {
		return visitImportedSeries(ctx, sets, false, func(ls labels.Labels, samples []sample, _ bool) error {
			if !hit.Present && ls.Len() == labelCount {
				point := samples[0]
				hit = FloatProbeHit{Value: point.Value, Present: true, Histogram: point.Histogram != nil}
			}
			return nil
		})
	})
	return hit, err
}

func (s *FloatProbeScratch) equalityMatchers(parsed []prom.Label) []*labels.Matcher {
	s.matchers = slices.Grow(s.matchers[:0], len(parsed))[:len(parsed)]
	s.selectors = s.selectors[:0]
	for i, label := range parsed {
		s.matchers[i] = labels.Matcher{Type: labels.MatchEqual, Name: label.Name, Value: label.Value}
		s.selectors = append(s.selectors, &s.matchers[i])
	}
	return s.selectors
}

func (s *FloatProbeScratch) findRow(part *sealedPart, key labels.Labels) (int, bool) {
	compare := func(row int) int {
		if part.index == nil {
			return labels.Compare(part.keys[row], key)
		}
		switch q := part.index.(type) {
		case *floatQueryIndex:
			names := q.layoutAt(q.rowIDs[row])
			offset := int(q.offsets[row] / 2)
			return compareProbeLabels(s.parsed, len(names), func(i int) (string, string) {
				return q.symbolAt(names[i]), q.valueAt(offset + i)
			})
		case *queryIndex:
			pairs := q.labelPairs(row)
			return compareProbeLabels(s.parsed, len(pairs)/2, func(i int) (string, string) {
				return q.symbolAt(pairs[2*i]), q.symbolAt(pairs[2*i+1])
			})
		case *mappedIndex:
			tuple := q.tuple(row)
			return compareProbeLabels(s.parsed, tuple.count, func(i int) (string, string) {
				return q.symbol(tuple.nameID(i)), q.symbol(tuple.valueID(i))
			})
		default:
			return labels.Compare(part.labelsAt(row, &s.rows), key)
		}
	}
	n := part.rowCount()
	row := sort.Search(n, func(i int) bool { return compare(i) >= 0 })
	return row, row != n && compare(row) == 0
}

func compareProbeLabels(key []prom.Label, count int, labelAt func(int) (string, string)) int {
	for i := range min(len(key), count) {
		name, value := labelAt(i)
		if order := cmp.Compare(name, key[i].Name); order != 0 {
			return order
		}
		if order := cmp.Compare(value, key[i].Value); order != 0 {
			return order
		}
	}
	return cmp.Compare(count, len(key))
}

func (s *FloatProbeScratch) probeSealed(ctx context.Context, part *sealedPart, row run, plan selectPlan, caches *readCaches, times []int64) error {
	data := partFrameCursor{ctx: ctx, part: part}
	if caches != nil {
		data.cache = &caches.blocks
		if caches.local != nil && len(caches.local.blocks) != 0 {
			data.frameShards = caches.local
		}
	}
	defer data.close()
	if plan.fastRows || part.frameDigests != nil {
		payload, err := data.runBytes(row, &s.raw)
		if err != nil {
			return err
		}
		if err := decodeSealedSourceRun(payload, part, row, &s.source, &s.run, false, &s.chunks); err != nil {
			return err
		}
	} else if err := readSealedSourceRun(&data, row, &s.buf, &s.source, &s.run, false, &s.chunks); err != nil {
		return err
	}
	var ok bool
	s.floats, ok = s.chunks.decodeFloatRun(ctx, &s.run, s.floats[:0])
	if ok {
		s.probeHead(s.floats, times)
		return nil
	}
	decoder := sampleDecoder{samples: s.points}
	samples, err := s.chunks.decode(ctx, &s.source, &decoder, &s.run)
	s.points = decoder.samples
	defer clear(s.points)
	if err != nil {
		return err
	}
	next := probeStart(times, row.MinMS)
	for _, point := range samples {
		for next < len(times) && times[next] < point.Timestamp {
			next++
		}
		if next == len(times) {
			break
		}
		if times[next] == point.Timestamp {
			if point.Histogram != nil {
				s.hits[next] = FloatProbeHit{Present: true, Histogram: true}
			} else {
				s.hits[next].add(point.Value)
			}
		}
	}
	return nil
}

func (s *FloatProbeScratch) probeHead(data []points.Point, times []int64) {
	start := sort.Search(len(data), func(i int) bool { return data[i].Timestamp >= times[0] })
	if start == len(data) {
		return
	}
	next := probeStart(times, data[start].Timestamp)
	for _, point := range data[start:] {
		for next < len(times) && times[next] < point.Timestamp {
			next++
		}
		if next == len(times) {
			break
		}
		if times[next] == point.Timestamp {
			s.hits[next].add(point.Value)
		}
	}
}

func (s *FloatProbeScratch) markComplex(times []int64, start, end int64) {
	for i := probeStart(times, start); i < len(times) && times[i] <= end; i++ {
		s.hits[i].complex = true
	}
}

func (h *FloatProbeHit) add(value float64) {
	if h.Histogram {
		return
	}
	if h.Present && math.Float64bits(value) != math.Float64bits(h.Value) &&
		(value == h.Value || math.IsNaN(value) || math.IsNaN(h.Value)) {
		// For signed zeros and NaNs, a one-timestamp Select can
		// depend on the order of the sources in the merge heap.
		h.complex = true
	}
	if !h.Present || value > h.Value {
		h.Value = value
	}
	h.Present = true
}

func probeStart(times []int64, start int64) int {
	return sort.Search(len(times), func(i int) bool { return times[i] >= start })
}

func probeIntersects(times []int64, start, end int64) bool {
	i := probeStart(times, start)
	return i < len(times) && times[i] <= end
}
