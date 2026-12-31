package prompart

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
)

func TestSelectQueryLimits(t *testing.T) {
	reader, _ := discoveryFixture(t)
	req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 14,
		Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "temperature", Type: "="}}}
	for _, tc := range []struct {
		reason string
		count  int64
		policy func(int64) prom.QueryLimits
	}{
		{prom.FetchedSeriesLimit, 3, func(n int64) prom.QueryLimits { return prom.QueryLimits{MaxFetchedSeries: n} }},
		{prom.FetchedChunksLimit, 4, func(n int64) prom.QueryLimits { return prom.QueryLimits{MaxFetchedChunks: n} }},
		{prom.FetchedSamplesLimit, 9, func(n int64) prom.QueryLimits { return prom.QueryLimits{MaxSamples: n} }},
	} {
		for _, bound := range []int64{0, tc.count + 1, tc.count, tc.count - 1} {
			t.Run(fmt.Sprintf("%s/%d", tc.reason, bound), func(t *testing.T) {
				rows, err := reader.SelectWithLimits(t.Context(), req, tc.policy(bound))
				if bound == tc.count-1 {
					want := fmt.Sprintf("per-tenant limit exceeded: %s (limit: %d)", tc.reason, bound)
					var limitErr *prom.QueryLimitError
					if rows != nil || !errors.As(err, &limitErr) || err.Error() != want {
						t.Fatalf("select = %v, %v; want %q", rows, err, want)
					}
					return
				}
				if err != nil || len(rows) != 3 {
					t.Fatalf("select returned %d rows: %v", len(rows), err)
				}
				want, err := reader.Select(t.Context(), req)
				if err != nil {
					t.Fatal(err)
				}
				var gotBytes, wantBytes bytes.Buffer
				if err := prom.WriteSelectResponse(t.Context(), &gotBytes, rows); err != nil {
					t.Fatal(err)
				}
				if err := prom.WriteSelectResponse(t.Context(), &wantBytes, want); err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(gotBytes.Bytes(), wantBytes.Bytes()) {
					t.Fatal("accounting changed an accepted select")
				}
			})
		}
	}
	t.Run("block series metadata charges refs without fetching samples", func(t *testing.T) {
		req.LabelsOnly = true
		for _, cap := range []int64{3, 4, 5} {
			got, err := reader.SelectWithLimits(t.Context(), req, prom.QueryLimits{
				MaxFetchedSeries: 3, MaxFetchedChunks: cap, MaxSamples: 1,
			})
			if cap == 3 {
				var limit *prom.QueryLimitError
				if got != nil || !errors.As(err, &limit) || limit.Reason != prom.FetchedChunksLimit || limit.Limit != cap {
					t.Fatalf("series cap %d = %v, %v", cap, got, err)
				}
			} else if err != nil || len(got) != 3 {
				t.Fatalf("series cap %d = %v, %v", cap, got, err)
			}
		}
	})
	t.Run("filtered names charge source rows before deduplication", func(t *testing.T) {
		_, err := reader.DiscoverLabels(t.Context(), req, prom.QueryLimits{MaxFetchedSeries: 3})
		var limit *SourceLabelLimitError
		if !errors.As(err, &limit) || limit.Limit != 3 || len(limit.Blocks) != 2 || limit.Blocks[0] >= limit.Blocks[1] {
			t.Fatalf("filtered names = %v, want the two overlapping source blocks", err)
		}
	})
}

func TestSelectSourceChunkByteLimit(t *testing.T) {
	reader, _ := discoveryFixture(t)
	req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 14,
		Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "temperature", Type: "="}}}
	rows, limit, err := reader.SelectWithChunkBytes(t.Context(), req, prom.QueryLimits{}, 1<<20)
	if err != nil || len(rows) != 3 || limit <= 1 {
		t.Fatalf("Select returned %d rows, %d source bytes, error %v", len(rows), limit, err)
	}

	for _, cap := range []int64{limit - 1, limit, limit + 1} {
		got, count, err := reader.SelectWithChunkBytes(t.Context(), req, prom.QueryLimits{}, cap)
		if cap < limit {
			var limitErr *prom.QueryLimitError
			if got != nil || !errors.As(err, &limitErr) || limitErr.Reason != prom.FetchedChunkBytesLimit || limitErr.Limit != cap {
				t.Fatalf("cap %d: Select returned %v, %v", cap, got, err)
			}
			continue
		}
		if err != nil || count != limit {
			t.Fatalf("cap %d: Select returned %d source bytes, error %v", cap, count, err)
		}
		var expected, actual bytes.Buffer
		if err := prom.WriteSelectResponse(t.Context(), &expected, rows); err != nil {
			t.Fatal(err)
		}
		if err := prom.WriteSelectResponse(t.Context(), &actual, got); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(expected.Bytes(), actual.Bytes()) {
			t.Fatal("accounting changed an accepted select")
		}
	}
}

func TestSelectQueryLimitsSingleBlockMatchesUnlimited(t *testing.T) {
	reader, _ := discoveryFixture(t)
	for _, end := range []int64{6, 14} {
		req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: end}
		want, err := reader.Select(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		if len(want) < 2 {
			t.Fatalf("expected several populated series, got %d", len(want))
		}
		limits := prom.QueryLimits{MaxFetchedSeries: int64(len(want))}
		got, err := reader.SelectWithLimits(t.Context(), req, limits)
		if err != nil {
			t.Fatal(err)
		}
		var expected, actual bytes.Buffer
		if err := prom.WriteSelectResponse(t.Context(), &expected, want); err != nil {
			t.Fatal(err)
		}
		if err := prom.WriteSelectResponse(t.Context(), &actual, got); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(actual.Bytes(), expected.Bytes()) {
			t.Fatalf("limits changed accepted Select at end %d", end)
		}

		limits.MaxFetchedSeries--
		_, err = reader.SelectWithLimits(t.Context(), req, limits)
		var limitErr *prom.QueryLimitError
		if !errors.As(err, &limitErr) || limitErr.Reason != prom.FetchedSeriesLimit || limitErr.Limit != limits.MaxFetchedSeries {
			t.Fatalf("unexpected limit error at end %d: %v", end, err)
		}
	}
}

func TestSelectChunkByteLimitBothSources(t *testing.T) {
	reader := NewFloatReader(ReaderOptions{})
	t.Cleanup(func() { _ = reader.Close() })
	const older int64 = 1797409000005
	const recent int64 = older + 24*60*60*1000
	name := string(prom.AppendValidatedName(nil, testTenant, "single", nil))
	headAt := func(ts int64) FloatHead {
		t.Helper()
		head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{
			testTenant: {{Name: name, Data: []points.Point{{Timestamp: ts, Value: 7}}}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return head
	}
	seal, err := PublishFloatSeal(t.Context(), filepath.Join(t.TempDir(), "seal"), v2part.PartID{1}, 1, 1, headAt(older), true)
	if err != nil {
		t.Fatal(err)
	}
	reader.InstallFloatSeal(seal, 0)
	reader.AppendFloatHead(headAt(recent))

	req := prom.SelectRequest{Tenant: testTenant, Start: older, End: recent}
	_, _, err = reader.SelectWithChunkBytes(t.Context(), req, prom.QueryLimits{}, 33)
	var failure *HeadQueryLimitError
	if !errors.As(err, &failure) || !failure.BothSources || failure.Reason != prom.FetchedChunkBytesLimit {
		t.Fatalf("mixed byte rejection = %v, want the rejection from both sources", err)
	}
	req.End = older
	_, _, err = reader.SelectWithChunkBytes(t.Context(), req, prom.QueryLimits{}, 33)
	if errors.As(err, &failure) || err == nil {
		t.Fatalf("block-only byte rejection = %v", err)
	}
}
