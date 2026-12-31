package v2core

import (
	"cmp"
	"context"
	"math"
	"slices"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// scanWindows yields archive's physical slots [first, last), each as its
// newest window at or before the frontier's, computed from stored versions
// (windowRecords). Copied orders are translated by the part bindings.
func (s *RollupSnapshot) scanWindows(ctx context.Context, name string, archive int, first, last int64, yield func(sealrollup.Record) error) error {
	m := s.metrics[name]
	c, meta := m.latest.schema(), m.latest.meta
	if meta.Version < 3 || meta.Frontier.Order == 0 && s.moves[m] == nil {
		return s.scanStoredArchive(ctx, name, archive, first, last, yield)
	}
	move := s.moves[m]
	var stored []sealrollup.Record
	if err := s.scanStoredArchive(ctx, name, archive, first, last, func(r sealrollup.Record) error {
		stored = append(stored, r)
		return nil
	}); err != nil {
		return err
	}
	if move != nil && move.authority != nil && moveAuthorityVisible(meta, move.authority) {
		for _, r := range move.authority.Coarse {
			if r.Archive != archive || r.Slot < first || r.Slot >= last {
				continue
			}
			kept := stored[:0]
			for _, old := range stored {
				if old.Sample.Time != r.Sample.Time {
					kept = append(kept, old)
				}
			}
			stored = kept
			if r.Kind != sealrollup.KindNone {
				stored = append(stored, r)
			}
		}
	}
	parts := s.metricParts(name, m)
	checkFine := archive == 1 && (move == nil || move.authority == nil || len(move.authority.Coarse) == 0)
	var top []sealrollup.Version
	var skipFine bool
	return windowRecords(c, meta, archive, first, last, stored, func(out []sealrollup.Version, l int, lo, hi int64, from uint64) ([]sealrollup.Version, error) {
		if l == 0 && checkFine {
			checkFine = false
			skipFine = fineHistorySettled(c, parts, top, first, last, meta.Frontier.MaxTime, s.hasCopied)
		}
		if l == 0 && skipFine {
			return out, ctx.Err()
		}
		before := len(out)
		err := s.eachPartRecord(ctx, name, m, parts, l, lo, hi, true, func(part *readPartMetric) bool {
			return move == nil && from > 0 && part.meta.Frontier.Order != 0 && part.meta.Frontier.Order < from
		}, func(r sealrollup.Record, origin partOrigin) error {
			v := r.Version()
			v.Seq, v.Class = r.Sample.Sequence, origin.Class
			out = append(out, v)
			return nil
		})
		if move != nil && move.authority != nil && moveAuthorityVisible(meta, move.authority) {
			for _, r := range move.authority.Coarse {
				if r.Archive != l || r.Slot < lo || r.Slot >= hi {
					continue
				}
				// This Mat is the union at adopt, so its bound covers both
				// classes. Original Mats describe only their source stream.
				kept := out[:before]
				for _, old := range out[before:] {
					if old.Time != r.Sample.Time || !old.Mat && !old.None {
						kept = append(kept, old)
					}
				}
				out = kept
				if err := moveVersionRecord(&r, nil); err != nil {
					return nil, err
				}
				v := r.Version()
				v.Seq, v.Class = move.authority.AtSeq, LivePart
				out = append(out, v)
			}
		}
		if checkFine && l == 1 {
			top = out
		}
		return out, err
	}, func(r sealrollup.Record) error {
		if move != nil && r.Order >= moveLiveOrder {
			r.Order -= moveLiveOrder
			r.Sample.Sequence = r.Order
		}
		return yield(r)
	}, move != nil)
}

// At the first coarse level, finer history is unnecessary when every possible
// event in the requested parent slots has already been covered at its epoch.
// Check the union of all parts: a wrapped fine slot can still be an input to
// an event from a different part.
func fineHistorySettled(c sealrollup.Config, parts []*readPartMetric, top []sealrollup.Version, first, last, newest int64, translated bool) bool {
	fine, coarse := c.Archives[0], c.Archives[1]
	open := newest / coarse.Step % coarse.Count
	if first <= open && open < last {
		return false
	}
	if len(parts) == 0 {
		return true
	}
	coverage := v2part.Coverage{MinTime: math.MaxInt64}
	var maxOrder uint64
	for _, p := range parts {
		d := p.part.descriptor
		if imported := p.part.imported; imported != nil {
			d = &imported.Descriptor
		}
		if d == nil || d.Coverage.MinClock == 0 || d.Coverage.MinExpiry == 0 || d.Coverage.MinTime <= 0 ||
			d.Coverage.MaxTime < d.Coverage.MinTime || d.Coverage.MaxTime > math.MaxUint32 {
			return false
		}
		// Native seals bound all admissions, including ghosts and older
		// versions. Portable parts bound their rows by event time instead.
		// Merge descriptors preserve both bounds from their inputs.
		cut := d.Coverage.MinClock - fine.Step*fine.Count
		if cut < fine.Step {
			return false
		}
		coverage.MinTime = min(coverage.MinTime, d.Coverage.MinTime, cut-cut%fine.Step)
		coverage.MaxTime = max(coverage.MaxTime, d.Coverage.MaxTime)
		coverage.MinExpiry = d.Coverage.MinExpiry
		order := sealrollup.Record{Delta: sealrollup.Delta{Order: d.Source.MaxOrder}}
		if translated && moveVersionRecord(&order, p.part.imported) != nil {
			return false
		}
		maxOrder = max(maxOrder, order.Order)
	}
	if copiedCoverageMisses(&coverage, coarse, first, last) {
		return true
	}
	lo, hi := coverage.MinTime/coarse.Step, coverage.MaxTime/coarse.Step
	base, end := lo%coarse.Count, hi%coarse.Count
	if lo/coarse.Count != hi/coarse.Count || maxOrder == 0 || maxOrder > math.MaxUint64>>4 {
		return false
	}
	start := max(first, base)
	end = min(last, end+1)
	if end-start > int64(len(top)) {
		return false
	}
	// Verify a complete run of covered epochs without scratch. Duplicates,
	// aliases and unsorted versions can use the regular descent.
	bound := sealrollup.Tick(maxOrder, 0)
	next := start
	for _, v := range top {
		s := v.Time / coarse.Step % coarse.Count
		if s < start || s >= end {
			continue
		}
		if s != next || v.Time != (lo+s-base)*coarse.Step || v.None || v.Ghost || v.Upto < bound {
			return false
		}
		next++
	}
	return next == end
}

// windowRecords yields archive's physical slots [first, last) in slot order,
// each slot as its newest window at or before the frontier's window, computed
// from stored versions by one lazy descent (sealrollup.ScanWindows): windows a
// merge settled stop at their written-down value, every level's physical
// range is read once. A slot keeps its stored per-slot winner (stored, the
// winners of the range) when that equals the computed value (its order then
// stays the stored one) or when its window has no value (an older epoch).
func windowRecords(c sealrollup.Config, meta metricMetadata, archive int, first, last int64, stored []sealrollup.Record, load func(dst []sealrollup.Version, l int, first, last int64, from uint64) ([]sealrollup.Version, error), yield func(sealrollup.Record) error, timeFirst ...bool) error {
	a := c.Archives[archive]
	open := meta.Frontier.MaxTime - meta.Frontier.MaxTime%a.Step
	phys := (open / a.Step) % a.Count
	// A physical range crosses the frontier at most once. Keep its one or
	// two time spans instead of expanding years of empty archive windows.
	var windows [][2]int64
	add := func(lo, hi, epoch int64) {
		start, end := max(int64(0), epoch+lo*a.Step), epoch+hi*a.Step
		if start < end {
			windows = append(windows, [2]int64{start, end})
		}
	}
	add(first, min(last, phys+1), open-phys*a.Step)
	add(max(first, phys+1), last, open-(phys+a.Count)*a.Step)
	var computed []sealrollup.Sample
	if err := sealrollup.ScanWindows(c, archive, windows, load, func(p sealrollup.Sample) {
		computed = append(computed, p)
	}, timeFirst...); err != nil {
		return err
	}
	if !slices.IsSortedFunc(stored, func(x, y sealrollup.Record) int { return cmp.Compare(x.Slot, y.Slot) }) {
		slices.SortStableFunc(stored, func(x, y sealrollup.Record) int { return cmp.Compare(x.Slot, y.Slot) })
	}
	i, j := 0, 0
	for i < len(stored) || j < len(computed) {
		p := a.Count
		if i < len(stored) {
			p = stored[i].Slot
		}
		if j < len(computed) {
			p = min(p, (computed[j].Time/a.Step)%a.Count)
		}
		var old *sealrollup.Record
		if i < len(stored) && stored[i].Slot == p {
			old = &stored[i]
			i++
		}
		var v sealrollup.Sample
		ok := j < len(computed) && (computed[j].Time/a.Step)%a.Count == p
		if ok {
			v = computed[j]
			j++
		}
		switch {
		case !ok && old == nil:
			continue
		case !ok, old != nil && old.Sample.Time == v.Time && old.Sample.Bits == v.Bits:
			if err := yield(*old); err != nil {
				return err
			}
			continue
		}
		v.Sequence >>= 4 // a tick (batch order, sub-step) back to its batch order
		if err := yield(sealrollup.Record{Delta: sealrollup.Delta{Archive: archive, Slot: p, Order: v.Sequence, Sample: v}}); err != nil {
			return err
		}
	}
	return nil
}
