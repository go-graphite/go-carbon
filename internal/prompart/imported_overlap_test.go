package prompart

import (
	"math"
	"os"
	"reflect"
	"strconv"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

func TestSelectImportedMatchesTSDB(t *testing.T) {
	dir := importFixture(t)
	source := readTSDBOracle(t, dir)
	part := importPinned(t, dir)
	if err := os.Rename(dir, dir+"-offline"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		start, end int64
		matchers   []*labels.Matcher
	}{
		{name: "all", start: -10, end: 10},
		{
			name: "regex and inclusive window", start: 0, end: 4,
			matchers: []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, prom.NameLabel, "alpha|gamma")},
		},
		{
			name: "negative match and absent label", start: -10, end: 10,
			matchers: []*labels.Matcher{
				labels.MustNewMatcher(labels.MatchNotEqual, prom.NameLabel, "gamma"),
				labels.MustNewMatcher(labels.MatchEqual, "optional", ""),
			},
		},
		{name: "sample at tombstone", start: 7, end: 7},
		{name: "exclusive block end", start: 11, end: 11},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := readMergedOracle(t, tc.start, tc.end, tc.matchers, source)
			got, err := SelectImported(t.Context(), []ImportedPart{part}, testTenant, tc.start, tc.end, tc.matchers...)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("select = %+v, %v, source = %+v", got, err, want)
			}
		})
	}
}

func TestSelectImportedOverlappingTSDBBlocks(t *testing.T) {
	ls := []prom.Label{{Name: prom.NameLabel, Value: "counter"}, {Name: "instance", Value: "edge"}}
	write := func(id byte, b blockBounds, points ...pointBits) string {
		t.Helper()
		return writeSourceBlockID(t, ulid.ULID{15: id}, b, []testSeries{
			{labels: ls, chunks: []chunks.Meta{floatChunk(t, chunkenc.NewXORChunk(), points...)}},
		}, nil)
	}
	left := write(1, blockBounds{0, 12}, pointBits{0, 11}, pointBits{5, 91}, pointBits{8, 8}, pointBits{10, 19})
	right := write(2, blockBounds{2, 14}, pointBits{2, 22}, pointBits{5, 31}, pointBits{8, 8}, pointBits{13, 23})
	a := importPinned(t, left)
	b := importPinned(t, right)
	sourceA, sourceB := readTSDBOracle(t, left), readTSDBOracle(t, right)
	for _, tc := range []struct{ start, end int64 }{{0, 13}, {5, 8}} {
		want := readMergedOracle(t, tc.start, tc.end, nil, sourceA, sourceB)
		// The Mimir conflict rule applies in both the wide and narrow window.
		for i := range want[0].Samples {
			if want[0].Samples[i].Timestamp == 5 {
				want[0].Samples[i].FloatBits = strconv.FormatUint(91, 16)
			}
		}
		for _, order := range [][]ImportedPart{{a, b}, {b, a}} {
			got, err := SelectImported(t.Context(), order, testTenant, tc.start, tc.end)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("window [%d,%d], select = %+v, %v, source merge = %+v", tc.start, tc.end, got, err, want)
			}
			var distinct, identical int
			for i, p := range got[0].Samples {
				if i > 0 && p.Timestamp <= got[0].Samples[i-1].Timestamp {
					t.Fatalf("out-of-order sample at %d", p.Timestamp)
				}
				switch p.Timestamp {
				case 5:
					if p.FloatBits != strconv.FormatUint(91, 16) {
						t.Fatalf("conflicting duplicate = %+v, want bits %x", p, 91)
					}
					distinct++
				case 8:
					identical++
				}
			}
			if distinct != 1 || identical != 1 {
				t.Fatalf("duplicate timestamps survived merge: %+v", got)
			}
		}
	}
}

// Feed source-index labels and directly decoded source chunks to Prometheus's
// series-set merge. This oracle never reads the sealed parts or their indexes.
func readMergedOracle(t *testing.T, start, end int64, matchers []*labels.Matcher, blocks ...[]oracleSeries) []RawSeries {
	t.Helper()
	sets := make([]storage.SeriesSet, 0, len(blocks))
	for _, block := range blocks {
		var rows []storage.Series
		for _, row := range block {
			builder := labels.NewScratchBuilder(len(row.labels))
			for _, label := range row.labels {
				builder.Add(label.Name, label.Value)
			}
			ls := builder.Labels()
			matches := true
			for _, m := range matchers {
				matches = matches && m.Matches(ls.Get(m.Name))
			}
			if !matches {
				continue
			}
			c := chunkenc.NewXORChunk()
			app, err := c.Appender()
			if err != nil {
				t.Fatal(err)
			}
			for _, p := range row.points {
				if p.Timestamp >= start && p.Timestamp <= end {
					app.Append(0, p.Timestamp, math.Float64frombits(p.Bits))
				}
			}
			if c.NumSamples() != 0 {
				rows = append(rows, &storage.SeriesEntry{Lset: ls, SampleIteratorFn: c.Iterator})
			}
		}
		sets = append(sets, &importedSeriesSet{remaining: rows})
	}
	merged := storage.NewMergeSeriesSet(sets, 0, storage.ChainedSeriesMerge)
	out := make([]RawSeries, 0)
	for merged.Next() {
		series := merged.At()
		row := RawSeries{Labels: series.Labels()}
		it := series.Iterator(nil)
		for it.Next() == chunkenc.ValFloat {
			ts, value := it.At()
			row.Samples = append(row.Samples, RawSample{Timestamp: ts, FloatBits: strconv.FormatUint(math.Float64bits(value), 16)})
		}
		if err := it.Err(); err != nil {
			t.Fatal(err)
		}
		out = append(out, row)
	}
	if err := merged.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}
