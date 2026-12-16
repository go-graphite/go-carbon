package prometheus

import (
	"slices"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
)

func TestRemoteWriteHeadLabelsOwnDecodedBytes(t *testing.T) {
	now := time.Unix(100, 0)
	input := func(metric, value string) prompb.TimeSeries {
		return prompb.TimeSeries{
			Labels: []prompb.Label{
				{Name: "z", Value: value}, {Name: "empty"}, {Name: "__name__", Value: metric}, {Name: "A", Value: "雪"},
			},
			Samples: []prompb.Sample{{Timestamp: now.UnixMilli(), Value: 1}},
		}
	}
	raw, err := snappy.Decode(nil, remoteWrite(t, input("_", "a#:%/"), input("other", "next")))
	if err != nil {
		t.Fatal(err)
	}
	collector := newWriteCollector("one.two", now, 10, false, nil)
	if err := decodeWrite(raw, true, false, &collector.rule, collector.add); err != nil {
		t.Fatal(err)
	}
	clear(raw)
	if collector.rejected != nil || len(collector.batch) != 2 {
		t.Fatalf("batch = %v, rejected = %v", collector.batch, collector.rejected)
	}
	for i, want := range [][]prom.Label{
		{{Name: "A", Value: "雪"}, {Name: "__name__", Value: "_"}, {Name: "z", Value: "a#:%/"}},
		{{Name: "A", Value: "雪"}, {Name: "__name__", Value: "other"}, {Name: "z", Value: "next"}},
	} {
		series := collector.batch[i]
		var got []prom.Label
		series.HeadLabels.Range(func(l labels.Label) { got = append(got, prom.Label{Name: l.Name, Value: l.Value}) })
		tenant, parsed, err := prom.Parse(series.Name)
		if !slices.Equal(got, want) || err != nil || tenant != "one.two" || !slices.Equal(parsed, want) {
			t.Fatalf("row %d: owned %v, parsed %v (tenant %q, err %v), want %v", i, got, parsed, tenant, err, want)
		}
	}
}
