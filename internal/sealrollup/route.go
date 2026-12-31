package sealrollup

import (
	"cmp"
	"fmt"
	"math"
	"slices"
)

// RouteInto retains the admission-routed raw versions of each original batch.
// It reads no history and computes no windows; merges own write-down.
// Records uses caller storage and is valid until that storage is reused.
func (p *Prepared) RouteInto(records []Record, prior Frontier, batches []Batch, w *Workspace) (SealPlan, error) {
	if prior.Policy != p.policy && (prior.Order != 0 || prior.Policy != ([32]byte{})) {
		return SealPlan{}, fmt.Errorf("stored rollup policy changed")
	}
	if len(batches) == 1 && len(batches[0].Points) == 1 {
		b := &batches[0]
		point := b.Points[0]
		if b.Order > prior.Order && b.Now > 0 && b.Now <= math.MaxUint32 && point.Time > 0 && point.Time <= math.MaxUint32 {
			next := Frontier{Order: b.Order, MaxTime: max(prior.MaxTime, point.Time), Policy: p.policy}
			records = records[:0]
			for archive, a := range p.config.Archives {
				if point.Time >= b.Now-a.Step*a.Count {
					record := rawRecord(archive, a, point, b.Order)
					record.Correction = record.Sample.Time <= prior.MaxTime
					records = append(records, record)
					break
				}
			}
			return SealPlan{Records: records, Next: next}, nil
		}
	}
	return p.routeBatches(records, prior, batches, w)
}

// routeBatches also reports validation errors for singleton input.
func (p *Prepared) routeBatches(records []Record, prior Frontier, batches []Batch, w *Workspace) (SealPlan, error) {
	next := prior
	next.Policy = p.policy
	count := 0
	for _, b := range batches {
		count += len(b.Points)
	}
	// With at most one point there can be no competing slot versions.
	single := count <= 1
	if !single {
		if w == nil {
			w = &Workspace{sparseOnly: true}
		}
		w.keep, w.updates, w.versions = true, w.updates[:0], w.versions[:0]
		w.preparePositions(p.config, count)
	}
	plan := SealPlan{Records: records[:0]}
	for _, b := range batches {
		if b.Order <= next.Order {
			return SealPlan{}, fmt.Errorf("rollup batch is not after frontier")
		}
		if b.Now <= 0 || b.Now > math.MaxUint32 {
			return SealPlan{}, fmt.Errorf("invalid batch clock")
		}
		next.Order = b.Order
		points := b.Points
		if len(points) > 1 {
			// Only batches that need sorting need a writable copy.
			w.points = append(w.points[:0], points...)
			slices.SortStableFunc(w.points, func(a, b Sample) int {
				if c := cmp.Compare(a.Time, b.Time); c != 0 {
					return c
				}
				return cmp.Compare(a.Sequence, b.Sequence)
			})
			points = w.points
		}
		for _, point := range points {
			if point.Time <= 0 || point.Time > math.MaxUint32 {
				return SealPlan{}, fmt.Errorf("timestamp outside storage range")
			}
			next.MaxTime = max(next.MaxTime, point.Time)
			for archive, a := range p.config.Archives {
				if point.Time < b.Now-a.Step*a.Count {
					continue
				}
				rec := rawRecord(archive, a, point, b.Order)
				if single {
					rec.Correction = rec.Sample.Time <= prior.MaxTime
					plan.Records = append(plan.Records, rec)
				} else {
					w.replace(key{archive, rec.Slot}, rec)
				}
				break
			}
		}
	}
	plan.Next = next
	if single {
		return plan, nil
	}
	bySlot := func(a, b Record) int {
		if c := cmp.Compare(a.Archive, b.Archive); c != 0 {
			return c
		}
		return cmp.Compare(a.Slot, b.Slot)
	}
	slices.SortFunc(w.updates, bySlot)
	slices.SortStableFunc(w.versions, bySlot)
	plan.Versions = len(w.versions)
	for _, list := range [][]Record{w.updates, w.versions} {
		for _, r := range list {
			r.Correction = r.Sample.Time <= prior.MaxTime
			plan.Records = append(plan.Records, r)
		}
	}
	return plan, nil
}

// The archive's step quotient gives both the ring slot and aligned timestamp.
func rawRecord(archive int, a Archive, point Sample, order uint64) Record {
	bucket := point.Time / a.Step
	return Record{Delta: Delta{archive, bucket % a.Count, order, Sample{bucket * a.Step, point.Bits, order}}, Kind: KindRaw}
}

// AggregateWindow consumes exact, time-ordered source winners. Failed XFF is
// absence of a replacement, so callers retain any older coarse physical slot.
func AggregateWindow(c Config, archive int, start int64, samples []Sample) (Sample, bool) {
	if len(samples) == 0 || float32(len(samples))/float32(c.Archives[archive].Step/c.Archives[archive-1].Step) < c.XFilesFactor {
		return Sample{}, false
	}
	return Sample{Time: start, Bits: math.Float64bits(aggregateSamples(c.Method, samples))}, true
}
