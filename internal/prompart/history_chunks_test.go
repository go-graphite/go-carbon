package prompart

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

func TestHistorySourceChunksOverlap(t *testing.T) {
	root := t.TempDir()
	alpha := []prom.Label{{Name: prom.NameLabel, Value: "alpha"}}
	a := floatChunk(t, chunkenc.NewXORChunk(), pointBits{0, 0}, pointBits{10, 0})
	b := floatChunk(t, chunkenc.NewXORChunk(), pointBits{20, 1}, pointBits{22, 1})
	c := floatChunk(t, chunkenc.NewXORChunk(), pointBits{5, 2}, pointBits{15, 2})
	for _, block := range []string{
		writeSourceBlockID(t, ulid.ULID{15: 1}, blockBounds{0, 30}, []testSeries{
			{labels: alpha, chunks: []chunks.Meta{a, b}},
			{labels: []prom.Label{{Name: prom.NameLabel, Value: "beta"}}, times: [][]int64{{0, 22}}},
		}, nil),
		writeSourceBlockID(t, ulid.ULID{15: 2}, blockBounds{0, 30}, []testSeries{
			{labels: alpha, chunks: []chunks.Meta{c}},
		}, nil),
		writeSourceBlockID(t, ulid.ULID{15: 3}, blockBounds{0, 30}, []testSeries{
			{labels: alpha, chunks: []chunks.Meta{a}},
		}, nil),
	} {
		if err := os.Rename(block, filepath.Join(root, filepath.Base(block))); err != nil {
			t.Fatal(err)
		}
	}
	history, err := OpenHistoryReader(t.Context(), map[string]string{testTenant: root})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = history.Close() })

	req := prom.SelectRequest{Tenant: testTenant, Start: 6, End: 20,
		Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "alpha", Type: "="}}}
	got, accounted, err := history.SelectSourceChunks(t.Context(), req, prom.QueryLimits{MaxFetchedSeries: 1}, 10000)
	if err != nil || len(got) != 1 || got[0].Labels.Get(prom.NameLabel) != "alpha" || len(got[0].Chunks) != 4 {
		t.Fatalf("source chunks = %v, %v", got, err)
	}
	for i, want := range []chunks.Meta{a, a, c, b} {
		chunk := got[0].Chunks[i]
		if chunk.MinTimeMs != want.MinTime || chunk.MaxTimeMs != want.MaxTime ||
			chunk.Type != prompb.Chunk_XOR || !bytes.Equal(chunk.Data, want.Chunk.Bytes()) {
			t.Fatalf("chunk %d = %+v, want %+v (%x)", i, chunk, want, want.Chunk.Bytes())
		}
	}
	_, sampleAccounted, err := history.SelectWithChunkBytes(t.Context(), req, prom.QueryLimits{}, accounted)
	if err != nil || accounted == 0 || sampleAccounted != accounted {
		t.Fatalf("accounted source bytes %d, sample source bytes %d, err=%v", accounted, sampleAccounted, err)
	}
	for _, tc := range []struct {
		limits prom.QueryLimits
		cap    int64
		reason string
	}{
		{prom.QueryLimits{MaxFetchedSeries: 1}, 0, prom.FetchedSeriesLimit},
		{prom.QueryLimits{MaxFetchedChunks: 3}, 0, prom.FetchedChunksLimit},
		{prom.QueryLimits{MaxSamples: 1}, 0, prom.FetchedSamplesLimit},
		{prom.QueryLimits{}, accounted - 1, prom.FetchedChunkBytesLimit},
	} {
		query := req
		if tc.limits.MaxFetchedSeries != 0 {
			query.Matchers = nil
		}
		rows, n, err := history.SelectSourceChunks(t.Context(), query, tc.limits, tc.cap)
		var limit *prom.QueryLimitError
		if rows != nil || n != 0 || !errors.As(err, &limit) || limit.Reason != tc.reason {
			t.Errorf("expected %s, got rows %v count %d err %v", tc.reason, rows, n, err)
		}
	}
	req.Start, req.End = 6, 6
	rows, _, err := history.SelectSourceChunks(t.Context(), req, prom.QueryLimits{MaxSamples: 1}, 0)
	if err != nil || len(rows) != 1 || len(rows[0].Chunks) != 3 {
		t.Fatalf("gap: %v, %v", rows, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := history.SelectSourceChunks(ctx, req, prom.QueryLimits{}, 0); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestHistorySourceChunksTombstones(t *testing.T) {
	block := importFixture(t)
	history, err := OpenHistoryReader(t.Context(), map[string]string{testTenant: filepath.Dir(block)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = history.Close() })
	req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 2,
		Matchers: []prom.Matcher{{Name: prom.NameLabel, Type: "=", Value: "alpha"}}}
	if _, _, err := history.SelectSourceChunks(t.Context(), req, prom.QueryLimits{}, 0); !errors.Is(err, ErrSelectSourceChunksDeclined) {
		t.Fatalf("partial tombstone: %v", err)
	}
	req.Matchers[0].Value = "beta"
	rows, _, err := history.SelectSourceChunks(t.Context(), req, prom.QueryLimits{}, 0)
	if err != nil || rows == nil || len(rows) != 0 {
		t.Fatalf("fully deleted source: %v, %v", rows, err)
	}
}
