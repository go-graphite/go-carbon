package prompart

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

func TestRecentSelectMatchesUnindexedSeals(t *testing.T) {
	t.Parallel()
	const tenant, metric, seals = "test", "recent", 24
	ctx := t.Context()
	root := t.TempDir()
	reader := NewFloatReader(ReaderOptions{PostingsCacheBytes: 1 << 20})
	reference := NewFloatReader(ReaderOptions{PostingsCacheBytes: 1 << 20})
	t.Cleanup(func() {
		if err := errors.Join(reader.Close(), reference.Close()); err != nil {
			t.Error(err)
		}
	})

	id := v2part.PartID{1}
	for i := 1; i <= seals; i++ {
		stamp := int64(i * 2)
		if i == 2 {
			stamp-- // Share a timestamp with the preceding seal.
		}
		write := func(zone, rack string, value float64) prom.WriteSeries {
			key := prom.AppendValidatedName(nil, tenant, metric, []prom.Label{
				{Name: "rack", Value: rack}, {Name: "zone", Value: zone},
			})
			return prom.WriteSeries{Name: string(key), Data: []points.Point{
				{Timestamp: stamp, Value: value}, {Timestamp: stamp + 1, Value: float64(i)},
			}}
		}
		rows := []prom.WriteSeries{
			write("eu-β", "rack,a", math.Float64frombits(0x7ff0000000000002)),
			write("eu-β", "rack,a=b", 2),
		}
		if i == seals {
			rows = append(rows, write("eu-β", "rack,a=b=c", 3))
		}
		head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{tenant: rows})
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(root, fmt.Sprint(i))
		seq := uint64(i)
		seal, err := PublishFloatSeal(ctx, path, id, seq, seq, head, true)
		if err != nil {
			t.Fatal(err)
		}
		reader.InstallFloatSeal(seal, 0)
		dense, err := OpenFloatSeal(ctx, path, id, seq, seq, false)
		if err != nil {
			t.Fatal(err)
		}
		reference.InstallFloatSeal(dense, 0)
	}
	req := prom.SelectRequest{Tenant: tenant, Start: 1, End: 2*seals + 1,
		Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: metric, Type: "="}}}
	for _, tc := range []struct {
		name   string
		limits prom.QueryLimits
		reason string
	}{
		{"unlimited", prom.QueryLimits{}, ""},
		{"accepted", prom.QueryLimits{MaxFetchedSeries: 3}, ""},
		{"series", prom.QueryLimits{MaxFetchedSeries: 2, MaxFetchedChunks: 2 * seals}, prom.FetchedSeriesLimit},
		{"chunks", prom.QueryLimits{MaxFetchedSeries: 3, MaxFetchedChunks: 2 * seals}, prom.FetchedChunksLimit},
		{"samples", prom.QueryLimits{MaxFetchedSeries: 3, MaxSamples: 4 * seals}, prom.FetchedSamplesLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, wantErr := reference.SelectWithLimits(ctx, req, tc.limits)
			got, gotErr := reader.SelectWithLimits(ctx, req, tc.limits)
			if tc.reason != "" {
				var expected, actual *prom.QueryLimitError
				if !errors.As(wantErr, &expected) || expected.Reason != tc.reason || want != nil ||
					!errors.As(gotErr, &actual) || *actual != *expected || got != nil {
					t.Fatalf("indexed returned %v, %v; unindexed returned %v, %v", got, gotErr, want, wantErr)
				}
				return
			}
			if gotErr != nil || wantErr != nil || len(got) != 3 || len(want) != 3 {
				t.Fatalf("indexed returned %d rows, %v; unindexed returned %d rows, %v", len(got), gotErr, len(want), wantErr)
			}
			var wantWire, gotWire bytes.Buffer
			if err := prom.WriteSelectResponse(ctx, &wantWire, want); err != nil {
				t.Fatal(err)
			}
			if err := prom.WriteSelectResponse(ctx, &gotWire, got); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(gotWire.Bytes(), wantWire.Bytes()) {
				t.Fatal("indexed and unindexed select responses differ")
			}
		})
	}
}

func TestImportedMergeMatchesStorageMerge(t *testing.T) {
	typed, generic := make([]storage.SeriesSet, 0, 40), make([]storage.SeriesSet, 0, 40)
	for source := range 40 {
		var rows []storage.Series
		for i, value := range []string{"a", "a,=", "a,=β", "branch", "longer", "z"} {
			if (source+i)%5 != 0 {
				rows = append(rows, newHistoricalSeries(labels.FromStrings("__name__", "recent", "job", value),
					[]sample{{Timestamp: 1, Value: float64(source)}}, nil))
			}
		}
		typed = append(typed, &importedSeriesSet{remaining: rows})
		generic = append(generic, &importedSeriesSet{remaining: rows})
	}
	merged := newImportedMerge(typed)
	var expected []storage.Series
	reference := storage.NewMergeSeriesSet(generic, 0, func(rows ...storage.Series) storage.Series {
		expected = rows
		return rows[0]
	})
	for reference.Next() {
		expected = nil
		want := reference.At()
		if !merged.next() {
			t.Fatal("merge ended early")
		}
		got, overlap := merged.at()
		if got != want || !slices.Equal(overlap, expected) {
			t.Fatalf("merge order differs for %s", want.Labels())
		}
	}
	if merged.next() || reference.Err() != nil {
		t.Fatalf("merge did not end together, reference error: %v", reference.Err())
	}
}
