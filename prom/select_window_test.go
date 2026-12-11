package prom

import (
	"math"
	"testing"
)

func TestReadWindowsIrregularGrid(t *testing.T) {
	// Selector timestamps include a negative offset from the evaluation grid.
	// Start and End clip the first and trailing windows respectively.
	for _, tc := range []struct {
		name  string
		req   SelectRequest
		width int64
	}{
		{"range", SelectRequest{Mode: SelectWindow, Func: "sum_over_time", Start: -21, End: 41,
			EvalStart: -17, EvalEnd: 41, Step: 13, Range: 7}, 7},
		{"lookback", SelectRequest{Mode: SelectLatest, Start: -21, End: 41,
			EvalStart: -17, EvalEnd: 41, Step: 13, Lookback: 15}, 15},
		{"instant", SelectRequest{Mode: SelectLatest, Start: -21, End: 41,
			EvalStart: -17, EvalEnd: -17, Lookback: 3}, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := tc.req
			windows, ok := req.ReadWindows()
			if !ok {
				t.Fatal("declined a valid window")
			}
			for from := req.Start - 2; from <= req.End+2; from++ {
				want := false
				for at := req.EvalStart; at <= req.EvalEnd; at += req.Step {
					want = want || from >= req.Start && from <= req.End && from <= at && from > at-tc.width
					if req.Step == 0 {
						break
					}
				}
				if got := windows.Overlaps(from, from); got != want {
					t.Fatalf("timestamp %d covered = %v, want %v", from, got, want)
				}
			}
		})
	}
}

func TestReadWindowsBoundaryArithmetic(t *testing.T) {
	lo := int64(math.MinInt64)
	req := SelectRequest{Mode: SelectLatest, Start: lo, End: lo + 6, EvalStart: lo, EvalEnd: lo + 5, Step: 4, Lookback: 1}
	w, ok := req.ReadWindows()
	if !ok || !w.Overlaps(lo, lo) || !w.Overlaps(lo+4, lo+4) || w.Overlaps(lo+5, lo+6) {
		t.Fatalf("invalid grid at min timestamp: %+v", w)
	}
	req.Lookback = math.MaxInt64
	if w, ok := req.ReadWindows(); !ok || !w.Covers(lo, lo+4) {
		t.Fatalf("overflow clipped the first window: %+v", w)
	}
	req.End, req.EvalEnd = math.MaxInt64, math.MaxInt64
	if _, ok := req.ReadWindows(); ok {
		t.Fatal("accepted an unrepresentable evaluation span")
	}
}
