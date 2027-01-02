package v2daemon

import (
	"crypto/sha256"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/points"
	"github.com/klauspost/compress/zstd"
)

// spec: Recovery after 3 sealed writes and 1 unsealed write reuses the valid sealed checkpoint without rewriting its prefix.
func TestPerfPrometheusSealCheckpointReplay(t *testing.T) {
	testPrometheusSealCheckpointReplay(t, true)
}

func TestPrometheusSealCheckpointFallback(t *testing.T) {
	testPrometheusSealCheckpointReplay(t, false)
}

func testPrometheusSealCheckpointReplay(t *testing.T, verifiedOnly bool) {
	t.Helper()
	for _, test := range []struct {
		name      string
		mutate    func(t *testing.T, latest, prior string)
		wantReuse bool
	}{
		{name: "verified", wantReuse: true},
		{name: "missing", mutate: func(t *testing.T, latest, _ string) {
			if err := os.Remove(latest); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "crc mismatch", mutate: func(t *testing.T, latest, _ string) {
			raw := readPromCheckpointTest(t, latest)
			raw[len(raw)-sha256.Size-1] ^= 1
			writePromCheckpointTest(t, latest, raw)
		}},
		{name: "foreign version", mutate: func(t *testing.T, latest, _ string) {
			raw := readPromCheckpointTest(t, latest)
			raw[len(promCheckpointMagic)-1] = '9'
			sum := sha256.Sum256(raw[:len(raw)-sha256.Size])
			copy(raw[len(raw)-sha256.Size:], sum[:])
			writePromCheckpointTest(t, latest, raw)
		}},
		{name: "stale frontier", mutate: func(t *testing.T, latest, prior string) {
			writePromCheckpointTest(t, latest, readPromCheckpointTest(t, prior))
		}},
		{name: "foreign owner", mutate: func(t *testing.T, latest, _ string) {
			raw := readPromCheckpointTest(t, latest)
			raw[len(promCheckpointMagic)] ^= 1
			sum := sha256.Sum256(raw[:len(raw)-sha256.Size])
			copy(raw[len(raw)-sha256.Size:], sum[:])
			writePromCheckpointTest(t, latest, raw)
		}},
		{name: "interrupted checkpoint", mutate: func(t *testing.T, latest, _ string) {
			if err := os.Remove(latest); err != nil {
				t.Fatal(err)
			}
			writePromCheckpointTest(t, latest+".tmp", []byte(promCheckpointMagic))
		}},
	} {
		if test.wantReuse != verifiedOnly {
			continue
		}
		check := func(t *testing.T) {
			cfg := PrometheusConfig{
				Path: t.TempDir(), SealInterval: time.Hour,
				OutOfOrderWindow: time.Minute, Reader: prompart.ReaderOptions{BlocksCacheBytes: 1 << 20},
			}
			open := func() *PrometheusStore {
				t.Helper()
				p, err := OpenPrometheusStore(t.Context(), cfg)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := p.Close(); err != nil {
						t.Error(err)
					}
				})
				return p
			}
			closeStore := func(p *PrometheusStore) {
				t.Helper()
				if err := p.Close(); err != nil {
					t.Fatal(err)
				}
			}
			series := func(tenant, value string, ts int64, bits uint64) prom.WriteSeries {
				name := string(prom.AppendValidatedName(nil, tenant, "metric", []prom.Label{{Name: "name", Value: value}}))
				return prom.WriteSeries{Name: name, Data: []points.Point{{Timestamp: ts, Value: math.Float64frombits(bits)}}}
			}
			appendSeries := func(p *PrometheusStore, tenant string, rows ...prom.WriteSeries) error {
				t.Helper()
				rejected, err := p.AppendPrometheus(t.Context(), tenant, rows)
				if err != nil {
					t.Fatal(err)
				}
				return rejected
			}
			const stale = 0x7ff0000000000002
			const negativeZero = 1 << 63
			p := open()
			if err := appendSeries(p, "one", series("one", "first", 100000, stale), series("one", "second", 100000, 1)); err != nil {
				t.Fatal(err)
			}
			closeStore(p)
			first := filepath.Join(p.checkpointDir(1), promCheckpointName)
			fixed := time.Unix(100, 0)
			if err := os.Chtimes(first, fixed, fixed); err != nil {
				t.Fatal(err)
			}

			p = open()
			if err := appendSeries(p, "one", series("one", "first", 110000, negativeZero)); err != nil {
				t.Fatal(err)
			}
			if err := appendSeries(p, "two", series("two", "first", 200000, 3)); err != nil {
				t.Fatal(err)
			}
			rejectBefore := appendSeries(p, "one", series("one", "second", 100000, 0))
			if rejectBefore == nil || !strings.Contains(rejectBefore.Error(), "sample-duplicate-timestamp") {
				t.Fatalf("latest point was not protected before restart: %v", rejectBefore)
			}

			type scalar struct {
				name string
				ts   int64
				bits uint64
			}
			read := func(p *PrometheusStore, tenant string) []scalar {
				t.Helper()
				req := prom.SelectRequest{Tenant: tenant, Start: 0, End: 300000,
					Matchers: []prom.Matcher{{Name: "__name__", Value: "metric", Type: "="}}}
				rows, err := p.Reader().Select(t.Context(), req)
				if err != nil {
					t.Fatal(err)
				}
				var got []scalar
				for _, row := range rows {
					for _, sample := range row.Samples {
						got = append(got, scalar{row.Labels.Get("name"), sample.Timestamp, math.Float64bits(sample.Value)})
					}
				}
				return got
			}
			wantOne := read(p, "one")
			wantTwo := read(p, "two")
			closeStore(p)
			latest := filepath.Join(p.checkpointDir(3), promCheckpointName)
			if test.mutate != nil {
				test.mutate(t, latest, first)
			}

			// A committed request after the seal has no checkpoint yet, as
			// after SIGKILL before the current head reaches the seal boundary.
			tail := series("one", "first", 120000, 0x7ff800000000003a)
			z, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
			if err != nil {
				t.Fatal(err)
			}
			defer z.Close()
			encoder := promJournalEncoder{zstd: z}
			payload, err := encoder.encode(promRequest{tenant: "one", batch: []prom.WriteSeries{tail}})
			if err != nil {
				t.Fatal(err)
			}
			var writer inputlog.RequestGroupWriter
			if err := writer.Write(filepath.Join(p.journal, promSequence("request", 4)), 4, [][]byte{payload}); err != nil {
				t.Fatal(err)
			}
			wantOne = []scalar{
				wantOne[0], wantOne[1], {"first", 120000, 0x7ff800000000003a}, wantOne[2],
			}
			p = open()
			if p.sealed != 3 || p.sequence != 4 || p.rows != 1 {
				t.Fatalf("frontier seal=%d sequence=%d tail=%d", p.sealed, p.sequence, p.rows)
			}
			info, err := os.Stat(first)
			if err != nil || info.ModTime().Equal(fixed) != test.wantReuse {
				t.Fatalf("expected checkpoint reuse=%t, stat=%v err=%v", test.wantReuse, info, err)
			}
			if got := read(p, "one"); !reflect.DeepEqual(got, wantOne) {
				t.Fatalf("tenant one after restart: got %#v want %#v", got, wantOne)
			}
			if got := read(p, "two"); !reflect.DeepEqual(got, wantTwo) {
				t.Fatalf("tenant two after restart: got %#v want %#v", got, wantTwo)
			}
			rejectAfter := appendSeries(p, "one", series("one", "second", 100000, 0))
			if rejectAfter == nil || rejectAfter.Error() != rejectBefore.Error() {
				t.Fatalf("sealed conflict before=%v after=%v", rejectBefore, rejectAfter)
			}
			rejected := appendSeries(p, "one", series("one", "first", 120000, 0))
			if rejected == nil || !strings.Contains(rejected.Error(), "sample-duplicate-timestamp") {
				t.Fatalf("tail point was not protected after restart: %v", rejected)
			}
			rejected = appendSeries(p, "one", series("one", "first", 59999, 0))
			if rejected == nil || !strings.Contains(rejected.Error(), "sample-timestamp-too-old") {
				t.Fatalf("tenant high water was not restored: %v", rejected)
			}
		}
		if verifiedOnly {
			check(t)
		} else {
			t.Run(test.name, check)
		}
	}
}

func readPromCheckpointTest(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func writePromCheckpointTest(t *testing.T, path string, raw []byte) {
	t.Helper()
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
}
