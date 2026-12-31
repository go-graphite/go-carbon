package carbonserver

import (
	"bytes"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/stretchr/testify/require"
)

const archiveFixtureWindow = 2 * time.Hour / time.Millisecond
const archiveFixtureSlice = 10 * time.Minute / time.Millisecond

func TestPromArchiveCompactionHTTP(t *testing.T) {
	const tenant, start = "example", int64(archiveFixtureWindow)
	batches := make([][]promwire.WriteSeries, 3)
	for i, offset := range []int64{1, int64(archiveFixtureSlice) + 1, int64(archiveFixtureWindow) + 1} {
		metrics := []string{"a", "z"}
		if i == 0 {
			metrics = append(metrics, "complete")
		}
		for _, metric := range metrics {
			batches[i] = append(batches[i], promwire.WriteSeries{
				Name: string(promwire.AppendValidatedName(nil, tenant, metric, nil)),
				Data: []points.Point{{Timestamp: start + offset, Value: math.Copysign(0, -1)},
					{Timestamp: start + offset + 10, Value: math.Float64frombits(value.StaleNaN)}},
			})
		}
	}
	compareArchiveCompaction(t, tenant, start, batches, 2, nil)
}

func compareArchiveCompaction(t *testing.T, tenant string, start int64, batches [][]promwire.WriteSeries,
	n int, census func([2]int64, [2]int64, int),
) {
	t.Helper()
	ctx, root, owner := t.Context(), t.TempDir(), v2part.PartID{1}
	old, next := prompart.NewFloatReader(prompart.ReaderOptions{}), prompart.NewFloatReader(prompart.ReaderOptions{})
	t.Cleanup(func() { require.NoError(t, old.Close()); require.NoError(t, next.Close()) })
	var inputs []prompart.FloatArchiveInput
	expected := make(map[string][]points.Point)
	var before [2]int64
	var sourceRows int
	for i, batch := range batches {
		sourceRows += len(batch)
		for _, row := range batch {
			expected[row.Name] = append(expected[row.Name], row.Data...)
		}
		head, _, err := prompart.PrepareArchiveFloatHead(map[string][]promwire.WriteSeries{tenant: batch})
		require.NoError(t, err)
		seq := uint64(i + 1)
		path := filepath.Join(root, fmt.Sprintf("seal-%d", seq))
		seal, err := prompart.PublishFloatSeal(ctx, path, owner, seq, seq, head, true)
		require.NoError(t, err)
		path = filepath.Join(root, fmt.Sprintf("archive-%d", seq))
		child, committed, err := prompart.PublishFloatArchive(ctx, path, owner, seq, seq, []prompart.FloatSeal{seal}, true, nil)
		require.NoError(t, seal.Close())
		require.NoError(t, err)
		require.True(t, committed)
		require.NoError(t, old.InstallFloatArchive(child, 0))
		input, err := prompart.OpenFloatArchiveForMerge(ctx, path, owner, seq, seq)
		require.NoError(t, err)
		inputs = append(inputs, input)
		if i < n && census != nil {
			totals := archivePayloadBytes(t, path)
			before[0] += totals[0]
			before[1] += totals[1]
		}
	}
	plan, err := prompart.PlanFloatArchiveCompaction(inputs, nil, start+int64(archiveFixtureWindow))
	require.NoError(t, err)
	first, last := plan.Ordinals()
	require.Equal(t, uint64(1), first)
	require.Equal(t, uint64(n), last)
	path := filepath.Join(root, "merged")
	out, committed, err := plan.Write(ctx, path, true)
	require.NoError(t, err)
	require.True(t, committed)
	require.NoError(t, out.Close())
	out, err = prompart.OpenFloatArchive(ctx, path, owner, first, last, true)
	require.NoError(t, err)
	require.NoError(t, next.InstallFloatArchive(out, 0))
	if n < len(batches) {
		suffix, err := prompart.OpenFloatArchive(ctx, filepath.Join(root, fmt.Sprintf("archive-%d", n+1)), owner, uint64(n+1), uint64(n+1), true)
		require.NoError(t, err)
		require.NoError(t, next.InstallFloatArchive(suffix, 0))
	}
	req := prom.SelectRequest{Tenant: tenant, Start: start, End: start + int64(archiveFixtureWindow) - 1}
	if n < len(batches) {
		req.End += int64(archiveFixtureWindow)
	}
	rows, err := next.Select(ctx, req)
	require.NoError(t, err)
	require.Len(t, rows, len(expected))
	var previous labels.Labels
	var count int
	for i, row := range rows {
		if i > 0 {
			require.Negative(t, labels.Compare(previous, row.Labels))
		}
		previous = row.Labels
		var tags []promwire.Label
		row.Labels.Range(func(l labels.Label) {
			if l.Name != promwire.NameLabel {
				tags = append(tags, promwire.Label{Name: l.Name, Value: l.Value})
			}
		})
		name := string(promwire.AppendValidatedName(nil, tenant, row.Labels.Get(promwire.NameLabel), tags))
		require.Contains(t, expected, name)
		require.Len(t, row.Samples, len(expected[name]))
		for j, p := range row.Samples {
			want := expected[name][j]
			require.Equal(t, want.Timestamp, p.Timestamp)
			require.Equal(t, math.Float64bits(want.Value), math.Float64bits(p.Value))
			require.Zero(t, p.StartTimestamp)
			require.Nil(t, p.Histogram)
			count++
		}
	}
	listener := NewCarbonserverListener(nil)
	listener.SetPromParts(old)
	listener.SetRequestTimeout(time.Minute)
	listener.SetPromAuxiliaryEnabled(true)
	mux := listener.newHTTPMux()
	fetch := func(source *prompart.Reader, request *http.Request, limits promwire.QueryLimits) *httptest.ResponseRecorder {
		listener.promParts = source
		policy, err := promwire.LoadQueryLimitPolicy(limits, "")
		require.NoError(t, err)
		listener.SetPromQueryLimits(policy)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, request)
		return w
	}
	for _, tc := range []struct {
		path, mode, cap string
		limits          promwire.QueryLimits
		status          int
	}{
		{promSelectPath, "", "", promwire.QueryLimits{}, 200},
		{promSelectPath, "xor", "", promwire.QueryLimits{}, 200},
		{promSelectPath, prom.SelectSourceChunksMode, "", promwire.QueryLimits{}, 200},
		{promSelectPath, prom.SelectSourceChunksMode, "1", promwire.QueryLimits{}, 400},
		{promSelectPath, "", "", promwire.QueryLimits{MaxFetchedSeries: 1}, 400},
		{promSelectPath, "", "", promwire.QueryLimits{MaxFetchedChunks: 1}, 400},
		{promSelectPath, "", "", promwire.QueryLimits{MaxSamples: 1}, 400},
		{promSelectPath, "", "1", promwire.QueryLimits{MaxFetchedSeries: 1, MaxFetchedChunks: 1}, 400},
		{promLabelsPath, "", "", promwire.QueryLimits{}, 200},
		{promLabelsPath, "", "", promwire.QueryLimits{MaxFetchedSeries: 1}, 400},
		{promLabelValuesPath, "", "", promwire.QueryLimits{}, 200},
	} {
		q := req
		if tc.path == promLabelsPath {
			q.Matchers = []prom.Matcher{{Name: promwire.NameLabel, Type: "=~", Value: ".+"}}
		}
		if tc.path == promLabelValuesPath {
			q.Label = promwire.NameLabel
		}
		headers := make(http.Header)
		headers.Set(prom.SelectChunksHeader, tc.mode)
		if tc.cap != "" {
			headers.Set(prom.SelectChunkBytesHeader, tc.cap)
		}
		request := func() *http.Request {
			r := windowSelectRequest(ctx, q, headers)
			r.URL.Path = tc.path
			return r
		}
		a, b := fetch(old, request(), tc.limits), fetch(next, request(), tc.limits)
		require.Equal(t, tc.status, a.Code)
		require.Equal(t, a.Code, b.Code, "%s %s", tc.path, tc.mode)
		require.Equal(t, a.Header(), b.Header(), "%s %s", tc.path, tc.mode)
		require.True(t, bytes.Equal(a.Body.Bytes(), b.Body.Bytes()), "%s %s: different response bodies", tc.path, tc.mode)
	}
	compactedRows := len(rows)
	for _, batch := range batches[n:] {
		compactedRows += len(batch)
	}
	for i, cap := range []int{compactedRows, sourceRows} {
		request := func() *http.Request {
			r := httptest.NewRequestWithContext(ctx, http.MethodGet, promCardinalityPath+"?mode=sealed", nil)
			r.Header.Set("X-Scope-OrgID", tenant)
			return r
		}
		limits := promwire.QueryLimits{MaxFetchedSeries: int64(cap)}
		a, b := fetch(old, request(), limits), fetch(next, request(), limits)
		require.Equal(t, []int{400, 200}[i], a.Code, "cardinality limit %d", cap)
		require.Equal(t, a.Code, b.Code, "cardinality limit %d", cap)
		require.True(t, bytes.Equal(a.Body.Bytes(), b.Body.Bytes()), "cardinality limit %d", cap)
	}
	if census != nil {
		census(before, archivePayloadBytes(t, path), count)
	}
}

func archivePayloadBytes(t *testing.T, dir string) (sizes [2]int64) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		for i, name := range []string{"index.bin", "data.part"} {
			file, err := os.Stat(filepath.Join(dir, entry.Name(), name))
			require.NoError(t, err)
			sizes[i] += file.Size()
		}
	}
	return sizes
}
