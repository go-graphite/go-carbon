package prompart

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/testutil/s3fixture"
	"github.com/go-graphite/go-carbon/mimirblocks"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

func TestHistoryS3Differential(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "examples", "archive", "team")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	for _, block := range []string{importFixture(t), historyS3HistogramBlock(t)} {
		if err := os.Rename(block, filepath.Join(dir, filepath.Base(block))); err != nil {
			t.Fatal(err)
		}
	}
	endpoint := s3fixture.Open(t, root)
	reader, err := OpenHistorySources(t.Context(), map[string]HistorySource{
		"example.file": {FileBucket: dir},
		"example.s3": {S3Bucket: &mimirblocks.S3Config{
			Client: endpoint.Client, Bucket: "examples", Prefix: "archive/team",
			CacheDir: t.TempDir(), HeaderCacheBytes: 1 << 20, PageCacheBytes: 1 << 20, DiskPageCacheBytes: 1 << 20,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	for _, tc := range []struct {
		name       string
		start, end int64
		matchers   []prom.Matcher
	}{
		{name: "all", start: -10, end: 15},
		{name: "inclusive endpoint", start: 5, end: 5},
		{name: "tombstones", start: 1, end: 2},
		{name: "finite set", start: -10, end: 15, matchers: []prom.Matcher{{Name: prom.NameLabel, Type: "=~", Value: "alpha|beta"}}},
		{name: "nonfinite regex", start: -10, end: 15, matchers: []prom.Matcher{{Name: prom.NameLabel, Type: "=~", Value: "a.*"}}},
		{name: "complement", start: -10, end: 15, matchers: []prom.Matcher{{Name: "optional", Type: "!=", Value: "east"}}},
		{name: "finite complement", start: -10, end: 15, matchers: []prom.Matcher{{Name: "optional", Type: "!~", Value: "east|west"}}},
		{name: "missing label", start: -10, end: 15, matchers: []prom.Matcher{{Name: "optional", Type: "=", Value: ""}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			file := prom.SelectRequest{Tenant: "example.file", Start: tc.start, End: tc.end, Matchers: tc.matchers}
			remote := file
			remote.Tenant = "example.s3"
			for _, only := range []bool{false, true} {
				file.LabelsOnly, remote.LabelsOnly = only, only
				want, err1 := reader.SelectWithLimits(ctx, file, prom.QueryLimits{})
				got, err2 := reader.SelectWithLimits(ctx, remote, prom.QueryLimits{})
				var a, b bytes.Buffer
				if err := errors.Join(err1, err2, prom.WriteSelectResponse(ctx, &a, want), prom.WriteSelectResponse(ctx, &b, got)); err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(a.Bytes(), b.Bytes()) {
					t.Fatalf("select wire differs for labels-only=%t", only)
				}
				if tc.name == "inclusive endpoint" && !only {
					histograms := 0
					for _, row := range got {
						for _, sample := range row.Samples {
							if sample.Timestamp == tc.end && sample.Histogram != nil {
								histograms++
							}
						}
					}
					if histograms != 2 {
						t.Fatalf("S3 returned %d histograms at inclusive endpoint, want 2", histograms)
					}
				}
			}
			for _, label := range []string{"", prom.NameLabel, "optional", "absent"} {
				file.Label, remote.Label = label, label
				want, err1 := reader.DiscoverLabels(ctx, file, prom.QueryLimits{})
				got, err2 := reader.DiscoverLabels(ctx, remote, prom.QueryLimits{})
				if err := errors.Join(err1, err2); err != nil || !slices.Equal(got, want) {
					t.Fatalf("label %q = %v, want %v, errors = %v", label, got, want, err)
				}
			}
		})
	}
	req := prom.SelectRequest{Tenant: "example.s3", Start: -10, End: 15}
	_, err = reader.SelectWithLimits(t.Context(), req, prom.QueryLimits{MaxFetchedSeries: 1})
	var limit *prom.QueryLimitError
	if !errors.As(err, &limit) || limit.Reason != prom.FetchedSeriesLimit {
		t.Fatalf("expected series limit, got %v", err)
	}
	req.Tenant = "example.other"
	rows, err := reader.SelectWithLimits(t.Context(), req, prom.QueryLimits{})
	if err != nil || len(rows) != 0 {
		t.Fatalf("unmounted tenant = %v, %v", rows, err)
	}
}

func historyS3HistogramBlock(t *testing.T) string {
	t.Helper()
	const timestamp = 5
	integer := chunkenc.NewHistogramChunk()
	integerApp, err := integer.Appender()
	if err != nil {
		t.Fatal(err)
	}
	h := &histogram.Histogram{Count: 2, ZeroCount: 2}
	if _, _, _, err := integerApp.AppendHistogram(nil, 0, timestamp, h, false); err != nil {
		t.Fatal(err)
	}

	floating := chunkenc.NewFloatHistogramChunk()
	floatApp, err := floating.Appender()
	if err != nil {
		t.Fatal(err)
	}
	fh := &histogram.FloatHistogram{Count: 1.5, ZeroCount: 1.5}
	if _, _, _, err := floatApp.AppendFloatHistogram(nil, 0, timestamp, fh, false); err != nil {
		t.Fatal(err)
	}

	return writeSourceBlockID(t, ulid.ULID{15: 2}, blockBounds{timestamp, timestamp + 1}, []testSeries{
		{
			labels: []prom.Label{{Name: prom.NameLabel, Value: "duration_float"}},
			chunks: []chunks.Meta{{Chunk: floating, MinTime: timestamp, MaxTime: timestamp}},
		},
		{
			labels: []prom.Label{{Name: prom.NameLabel, Value: "duration_int"}},
			chunks: []chunks.Meta{{Chunk: integer, MinTime: timestamp, MaxTime: timestamp}},
		},
	}, nil)
}
