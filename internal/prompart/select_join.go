package prompart

import (
	"context"
	"math"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/prom"
)

// ApplyJoinKeys preserves the labels and order of all rows in the ordinary
// result. It drops samples only after checking that the unmatched rows are
// safe to omit. A duplicate unmatched tuple could still cause a cardinality
// error during local evaluation, even when it produces no output samples.
func ApplyJoinKeys(ctx context.Context, req prom.SelectRequest, rows []prom.SelectSeries) (prom.SelectJoinStats, error) {
	peer := req.JoinPeer && len(req.JoinLabels) == 0 && len(req.JoinKeys) == 0 && req.JoinSeriesLimit == 0
	if !peer && (!req.ValidJoinKeys() || req.JoinPeer || uint64(len(rows)) > uint64(req.JoinSeriesLimit)) {
		return prom.SelectJoinStats{}, nil
	}
	keys := make(map[string]bool, len(req.JoinKeys))
	for _, key := range req.JoinKeys {
		keys[key] = false
	}
	unmatched := make(map[string]struct{})
	var skip []int
	var stats prom.SelectJoinStats
	var tuple []byte
	for i, row := range rows {
		if err := ctx.Err(); err != nil {
			return prom.SelectJoinStats{}, err
		}
		for j, sample := range row.Samples {
			if sample.Histogram != nil || sample.StartTimestamp != 0 ||
				j > 0 && sample.Timestamp <= row.Samples[j-1].Timestamp {
				return prom.SelectJoinStats{}, nil
			}
		}
		if peer {
			continue
		}
		if int64(len(row.Samples)) > math.MaxInt64-stats.SourceSamples {
			return prom.SelectJoinStats{}, nil
		}
		stats.SourceSamples += int64(len(row.Samples))
		tuple = appendSourceLabelKey(tuple[:0], row.Labels, req.JoinLabels)
		if matched, wanted := keys[string(tuple)]; wanted {
			if !matched {
				keys[string(tuple)] = true
				stats.MatchedTuples++
			}
			continue
		}
		if _, seen := unmatched[string(tuple)]; seen {
			return prom.SelectJoinStats{}, nil
		}
		unmatched[string(tuple)] = struct{}{}
		skip = append(skip, i)
	}
	if peer {
		return prom.SelectJoinStats{Peer: true}, nil
	}
	// A smaller body must not change any ordinary wire encoding error.
	for _, i := range skip {
		if err := promwire.ValidateSelectResponse(ctx, rows[i:i+1]); err != nil {
			return prom.SelectJoinStats{}, err
		}
	}
	for _, i := range skip {
		rows[i].Samples = nil
	}
	stats.SkippedSeries = len(skip)
	if stats.SkippedSeries == 0 {
		stats.SourceSamples = 0
	}
	return stats, ctx.Err()
}
