package prompart

import (
	"errors"
	"strconv"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
)

func TestHistoryChunkRejectionBatch(t *testing.T) {
	const rows = 125001
	const chunkLimit = 1000000
	const seriesLimit = 200000
	limit := &prom.QueryLimitError{Reason: prom.FetchedChunksLimit, Limit: chunkLimit}
	for _, tc := range []struct {
		name      string
		extraEach int
		want      int
	}{
		{name: "115000", extraEach: 2, want: 115000},
		{name: "120000", extraEach: 4, want: 120000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tally := newHistoryChunkTally(seriesLimit, chunkLimit)
			keys := make([]labels.Labels, rows)
			for i := range keys {
				keys[i] = labels.FromStrings("__name__", "demo_metric", "instance", strconv.Itoa(i+rows))
				if i%2 == 0 {
					tally.add(keys[i], 4)
				}
			}
			// The next block has every series. Charge the overlapping
			// labels twice without changing their place in the stream.
			for i := range keys {
				count := int64(4)
				if i%2 != 0 {
					count += 4
				}
				if i%tc.extraEach == 0 {
					count++
				}
				tally.add(keys[i], count)
			}
			err := tally.rejection(limit)
			var stream *HistoryChunkLimitError
			if !errors.As(err, &stream) || stream.SeriesIndex != tc.want || !errors.Is(err, limit) {
				t.Fatalf("rejection = %#v, want chunk limit with index %d", err, tc.want)
			}
		})
	}
}
