package prompart

import (
	"bytes"
	"errors"
	"math"
	"os"
	"reflect"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/labels"
)

func TestSealSymbolReuseCheckpointBytes(t *testing.T) {
	layouts := []labels.Labels{
		labels.FromStrings("__name__", "service_duration", "app", "api", "extra", "one", "host", "host", "zone", ""),
		labels.FromStrings("__name__", "service_duration", "app", "api", "host", "one", "zone", ""),
		labels.FromStrings("__name__", "service_duration", "app", "api", "extra", "one", "host", "one", "zone", ""),
		labels.FromStrings("__name__", "service_duration", "app", "api", "extra", "two", "host", "host", "zone", "extra"),
	}
	withoutMetric := []labels.Labels{
		labels.FromStrings("app", "", "host", "app"),
		labels.EmptyLabels(),
		labels.FromStrings("host", ""),
		labels.FromStrings("zone", ""),
	}
	for _, tc := range []struct {
		name string
		keys []labels.Labels
	}{
		{"layout changes", layouts},
		{"missing metric", withoutMetric},
		{"single row", layouts[:1]},
		{"real-shaped", sealIndexKeys(1024)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			got, want := buildSealTestIndex(ctx, tc.keys), referenceSealIndex(tc.keys)
			var counted uint64
			for _, key := range tc.keys {
				counted += uint64(key.Len())
			}
			b, err := newCountedSealQueryIndexBuilder(ctx, len(tc.keys), counted)
			if err != nil {
				t.Fatal(err)
			}
			for _, key := range tc.keys {
				var row []prom.Label
				key.Range(func(l labels.Label) { row = append(row, prom.Label{Name: l.Name, Value: l.Value}) })
				b.addSealRow(row)
			}
			if !reflect.DeepEqual(got, &want) || !reflect.DeepEqual(b.finishSeal(), &want) {
				t.Fatal("symbols, offsets, pair IDs or postings differ from the map builder")
			}
			root, err := os.OpenRoot(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			digest := v2part.Digest{1}
			write := func(q *queryIndex) []byte {
				t.Helper()
				p := sealedPart{index: compactFloatIndex(q), runs: make([]run, len(tc.keys))}
				if err := writeFloatIndexCheckpoint(ctx, root, digest, &p, nil); err != nil {
					t.Fatal(err)
				}
				data, err := root.ReadFile(floatIndexCheckpointName(digest))
				if err != nil {
					t.Fatal(err)
				}
				return data
			}
			// Each case has a single postings key, so checkpoint map order is fixed.
			if !bytes.Equal(write(got), write(&want)) {
				t.Fatal("serialized checkpoint differs from the map builder")
			}
		})
	}
}

func TestSealUsesProvenHeadLabelCount(t *testing.T) {
	const tenant = "tenant"
	series := func(value string, stamp int64, hinted bool) prom.WriteSeries {
		ls := []prom.Label{{Name: prom.NameLabel, Value: "metric"}, {Name: "label", Value: value}}
		s := prom.WriteSeries{Name: prom.Name(tenant, ls), Data: []points.Point{{Timestamp: stamp}}}
		if hinted {
			s.HeadLabels = prom.NewWriteLabels(labels.FromStrings("__name__", "metric", "label", value), len(ls))
		}
		return s
	}
	head := func(series ...prom.WriteSeries) sealedPart {
		t.Helper()
		h, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{tenant: series})
		if err != nil {
			t.Fatal(err)
		}
		return h.blocks[0].part
	}
	first, second := series("a", 1, true), series("a", 2, true)
	third := series("b", 3, false) // The head parser also knows the decoded count.
	left, right := head(first), head(second, third)
	merged, ok := mergeFloatHeadRows(tenant, []*sealedPart{&left, &right}, []prom.WriteSeries{first, second, third}, false)
	if !ok || left.headLabelCount != 2 || right.headLabelCount != 4 ||
		len(merged.keys) != 2 || merged.headLabelCount != 4 {
		t.Fatalf("incorrect count across merged heads: left=%d, right=%d, merged=%d, merged rows=%d, ok=%t",
			left.headLabelCount, right.headLabelCount, merged.headLabelCount, len(merged.keys), ok)
	}
	first.HeadLabels = prom.WriteLabels{Labels: first.HeadLabels.Labels}
	unknown := head(first)
	merged, ok = mergeFloatHeadRows(tenant, []*sealedPart{&unknown, &right}, []prom.WriteSeries{first, second, third}, false)
	if !ok || merged.headLabelCount != 0 {
		t.Fatalf("unknown count became known: count=%d, ok=%t", merged.headLabelCount, ok)
	}
	if _, err := newCountedSealQueryIndexBuilder(t.Context(), 1, uint64(math.MaxUint32)/2+1); !errors.Is(err, errQueryIndexCapacity) {
		t.Fatalf("oversized count: %v", err)
	}
}
