package prom

import (
	"context"
	"slices"
)

// RangeResult describes the raw series and samples replaced by a range result.
// Callers use the source counts for fetch accounting and verify the signature
// against the request and decoded response before accepting the result.
type RangeResult struct {
	Series, Samples int64
	Signature       string
}

// CanPushSelectRange reports whether the range function and grid are eligible
// for evaluation. An eligible request can still decline based on its samples.
func CanPushSelectRange(req SelectRequest) bool {
	_, ok := newRangeEvaluator(req)
	return ok
}

// EvaluateSelectRange evaluates a bounded batch of ordered raw rows. A nil
// result with a nil error asks the caller to use the original rows for PromQL.
// Empty evaluated series keep their source labels for the caller's metadata
// phase. The caller also owns label removal and evaluation-time offsets.
func EvaluateSelectRange(ctx context.Context, req SelectRequest, raw []SelectSeries) ([]SelectSeries, *RangeResult, error) {
	eval, ok := newRangeEvaluator(req)
	if !ok || len(raw) > maxRangeCells {
		return nil, nil, nil
	}
	var counts RangeResult
	var out []SelectSeries
	var scratch []SelectSample
	var cells int
	for _, row := range raw {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if row.Packed != nil || len(row.XORChunks) != 0 || len(row.Samples) == 0 {
			return nil, nil, nil
		}
		scratch, ok = eval.add(ctx, row.Samples, scratch[:0])
		// Frames with just labels also take space and are bounded here.
		cells += 1 + len(scratch)
		if !ok || cells > maxRangeCells {
			return nil, nil, ctx.Err()
		}
		out = append(out, SelectSeries{Labels: row.Labels, Samples: slices.Clone(scratch)})
		counts.Series++
		counts.Samples += int64(len(row.Samples))
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return out, &counts, nil
}
