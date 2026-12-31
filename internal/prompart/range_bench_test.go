package prompart

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/prom"
)

// BenchmarkSelectRange uses captured v4 Select requests and an imported
// block covering their fetch bounds. Each *.select file is a request body.
// Only range evaluation is timed. The raw fetch runs once per input.
func BenchmarkSelectRange(b *testing.B) {
	store, offers := os.Getenv("PROM_RANGE_BENCH_STORE"), os.Getenv("PROM_RANGE_BENCH_OFFERS")
	if store == "" || offers == "" {
		b.Skip("set PROM_RANGE_BENCH_STORE and PROM_RANGE_BENCH_OFFERS")
	}
	files, err := filepath.Glob(filepath.Join(offers, "*.select"))
	if err != nil || len(files) == 0 {
		b.Fatalf("load captured offers: %d files, %v", len(files), err)
	}
	opt := ReaderOptions{UseImportedIndexes: true, PostingsCacheBytes: 32 << 20, BlocksCacheBytes: 128 << 20}
	reader, err := OpenReaderWithOptions(b.Context(), store, opt)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = reader.Close() })
	for _, file := range files {
		b.Run(strings.TrimSuffix(filepath.Base(file), ".select"), func(b *testing.B) {
			wire, err := os.ReadFile(file)
			if err != nil {
				b.Fatal(err)
			}
			req, err := promwire.DecodeSelectRequest(wire)
			if err != nil {
				b.Fatal(err)
			}
			rawReq := req
			rawReq.Mode = 0
			raw, err := reader.Select(b.Context(), rawReq)
			if err != nil || len(raw) == 0 {
				b.Fatalf("fetch raw input: %d rows, %v", len(raw), err)
			}
			b.ReportAllocs()
			var rows []prom.SelectSeries
			var counts *prom.RangeResult
			for b.Loop() {
				rows, counts, err = prom.EvaluateSelectRange(b.Context(), req, raw)
				if err != nil || counts == nil {
					b.Fatalf("range offer declined: %v", err)
				}
			}
			b.ReportMetric(float64(counts.Series), "source-series/op")
			b.ReportMetric(float64(counts.Samples), "source-samples/op")
			b.ReportMetric(float64(len(rows)), "result-series/op")
		})
	}
}
