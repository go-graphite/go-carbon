package v2read

import (
	"context"
	"slices"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
)

// touchedRanges lists, per archive, the physical slots one request can
// observe: the render window of the archive Render selects (plus one slot for
// its empty-window probe), and every slot the pending reducer reads. For each
// pending point that is its slot in every archive and the finer-archive window
// feeding each coarse bucket it touches. A base holding exactly these slots
// renders the same bits as the full-history base.
func touchedRanges(archives []Archive, batches []sealrollup.Batch, from, until, now int64) [][]SlotRange {
	out := make([][]SlotRange, len(archives))
	add := func(archive int, start, end int64) {
		rs, n := SlotRanges(archives[archive], start, end)
		out[archive] = append(out[archive], rs[:n]...)
	}
	if archive, from, until, _ := selectArchive(archives, from, until, now); archive >= 0 {
		step := archives[archive].Step
		add(archive, alignNext(from, step), alignNext(until, step)+step)
	}
	for _, b := range batches {
		for _, p := range b.Points {
			for archive, a := range archives {
				start := p.Time - p.Time%a.Step
				add(archive, start, start+a.Step)
				if archive > 0 {
					add(archive-1, start, start+a.Step)
				}
			}
		}
	}
	for archive, rs := range out {
		slices.SortFunc(rs, func(a, b SlotRange) int { return int(a.From - b.From) })
		merged := rs[:0]
		for _, r := range rs {
			if n := len(merged); n > 0 && r.From <= merged[n-1].Until {
				merged[n-1].Until = max(merged[n-1].Until, r.Until)
				continue
			}
			merged = append(merged, r)
		}
		out[archive] = merged
	}
	return out
}

// rangeBase reads only the touched slots of one name. Physical winners resolve
// per slot, so each slot equals the full-history read. HasArchive falls back to
// the stored archive for its whole-archive question.
func (m *metricState) rangeBase(ctx context.Context, ranges [][]SlotRange) (*resolvedSource, error) {
	var records []sealrollup.Record
	for archive, rs := range ranges {
		for _, r := range rs {
			err := m.sealed.ScanArchive(ctx, m.name, archive, r.From, r.Until, func(record sealrollup.Record) error {
				records = append(records, record)
				return nil
			})
			if err != nil {
				return nil, err
			}
		}
	}
	source := newResolvedSource(m.meta.ID, m.policy.Config.Archives, records)
	source.stored = m.hasSealedArchive
	return source, nil
}
