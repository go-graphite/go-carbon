package v2read

import (
	"math"

	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// MaxRenderPoints bounds per-series output and scratch in the offline reader.
const MaxRenderPoints = 1 << 20

// Series contains the selected archive's aligned bounds and float values.
// Missing slots contain the same NaN used by classic Whisper.
type Series struct {
	Metric
	From, Until, Step int64
	Values            []float64
}

func alignNext(t, step int64) int64 {
	offset := t % step
	if offset < 0 {
		offset += step
	}
	return t - offset + step
}

func renderBounds(policy sealrollup.Config, from, until, now int64) (archive int, start, end int64, ok bool, err error) {
	if from > until || now < 0 || now > math.MaxUint32 {
		return 0, 0, 0, false, ErrRange
	}
	last := policy.Archives[len(policy.Archives)-1]
	oldest := now - last.Step*last.Count
	if from > now || until < oldest {
		return 0, 0, 0, false, nil
	}
	from, until = max(from, oldest), min(until, now)
	for i, a := range policy.Archives {
		if a.Step*a.Count >= now-from {
			return i, alignNext(from, a.Step), alignNext(until, a.Step), true, nil
		}
	}
	return 0, 0, 0, false, ErrRange
}

// slotRanges lists the at most two physical spans touched by the render in
// ascending key order. A zero-width query probes the whole archive for data.
func slotRanges(first, n, count int64) ([2]v2part.SlotRange, int) {
	if n == 0 || n >= count {
		return [2]v2part.SlotRange{{From: 0, Until: count}}, 1
	}
	end := first + n
	if end > count {
		return [2]v2part.SlotRange{{From: 0, Until: end - count}, {From: first, Until: count}}, 2
	}
	return [2]v2part.SlotRange{{From: first, Until: end}}, 1
}
