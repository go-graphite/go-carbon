package prompart

import (
	"slices"
	"testing"

	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

func TestSourceWindowBoundaries(t *testing.T) {
	chunk := func(start, end int64) sourceChunk {
		return sourceChunk{Meta: chunks.Meta{MinTime: start, MaxTime: end}}
	}
	run := sourceRun{
		chunks:  []sourceChunk{chunk(-9, -1), chunk(0, 3), chunk(5, 8), chunk(10, 12), chunk(14, 17)},
		deleted: tombstones.Intervals{{Mint: 5, Maxt: 8}, {Mint: 11, Maxt: 12}},
	}
	for _, test := range []struct {
		name       string
		start, end int64
		wantChunks int64
	}{
		{"ends on start", 3, 4, 1},
		{"starts on end", 9, 10, 1},
		{"spans window", 1, 2, 1},
		{"fully deleted", 6, 8, 0},
		{"between chunks", 4, 4, 0},
		{"includes both endpoints", -1, 0, 2},
		{"partially deleted", 11, 12, 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := (sourceWindow{test.start, test.end}).countChunks(run); got != test.wantChunks {
				t.Fatalf("chunks = %d, want %d", got, test.wantChunks)
			}
		})
	}
	points := []sample{{Timestamp: 0}, {Timestamp: 3}, {Timestamp: 10}, {Timestamp: 14}}
	if got := (sourceWindow{3, 10}).samples(points); !slices.Equal(got, points[1:3]) {
		t.Fatalf("samples on closed boundaries = %v", got)
	}
}
