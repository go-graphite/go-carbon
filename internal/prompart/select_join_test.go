package prompart

import (
	"math"
	"testing"

	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
)

func TestJoinDemandKeepsSourceRows(t *testing.T) {
	negativeZero := math.Copysign(0, -1)
	first := labels.FromStrings("__name__", "m", "a", "x\x00y", "b", "z")
	second := labels.FromStrings("__name__", "m", "a", "x", "b", "y\x00z")
	// A delimiter-only encoding would collide on these two tuples.
	req := prom.SelectRequest{JoinLabels: []string{"a", "b"}, JoinKeys: []string{"\x03x\x00y\x01z"}, JoinSeriesLimit: 2}
	rows := []prom.SelectSeries{
		{Labels: first, Samples: []prom.SelectSample{{Timestamp: 12, Value: negativeZero}}},
		{Labels: second, Samples: []prom.SelectSample{{Timestamp: 15, Value: 7}}},
	}
	want := prom.SelectJoinStats{MatchedTuples: 1, SkippedSeries: 1, SourceSamples: 2}
	if got, err := ApplyJoinKeys(t.Context(), req, rows); err != nil || got != want {
		t.Fatalf("join stats %+v, error %v", got, err)
	}
	if !labels.Equal(rows[0].Labels, first) || !labels.Equal(rows[1].Labels, second) ||
		len(rows[0].Samples) != 1 || !math.Signbit(rows[0].Samples[0].Value) || len(rows[1].Samples) != 0 {
		t.Fatalf("checked source rows %+v", rows)
	}
}

func TestJoinDemandDeclinesDuplicateOrMalformedTuples(t *testing.T) {
	req := prom.SelectRequest{JoinLabels: []string{"site"}, JoinKeys: []string{"\x04west"}, JoinSeriesLimit: 2}
	rows := []prom.SelectSeries{
		{Labels: labels.FromStrings("region", "x"), Samples: []prom.SelectSample{{Timestamp: 1, Value: 1}}},
		{Labels: labels.FromStrings("region", "y"), Samples: []prom.SelectSample{{Timestamp: 2, Value: 2}}},
	}
	// Both rows have the same unmatched tuple because site is absent.
	for _, r := range []prom.SelectRequest{
		req,
		{JoinLabels: req.JoinLabels, JoinKeys: []string{"\x84\x00west"}, JoinSeriesLimit: 2},
		{JoinLabels: req.JoinLabels, JoinKeys: req.JoinKeys, JoinSeriesLimit: 1},
	} {
		if got, err := ApplyJoinKeys(t.Context(), r, rows); err != nil || got != (prom.SelectJoinStats{}) ||
			len(rows[0].Samples) != 1 || len(rows[1].Samples) != 1 {
			t.Fatalf("decline altered rows or returned an acknowledgement: %+v %+v %v", rows, got, err)
		}
	}
}
