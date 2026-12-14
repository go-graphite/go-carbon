package v2daemon

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
)

func TestPrometheusStoreReplay(t *testing.T) {
	ctx := context.Background()
	cfg := PrometheusConfig{Path: t.TempDir(), SealInterval: time.Hour, OutOfOrderWindow: time.Minute}
	open := func() *PrometheusStore {
		t.Helper()
		p, err := OpenPrometheusStore(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })
		return p
	}
	p := open()
	if second, err := OpenPrometheusStore(ctx, cfg); err == nil {
		_ = second.Close()
		t.Fatal("two native owners acquired the root")
	}
	stale := uint64(0x7ff0000000000002)
	write := func(p *PrometheusStore, ts int64, bits uint64, rejection string) {
		t.Helper()
		name := string(prom.AppendValidatedName(nil, "one", "metric", nil))
		batch := []prom.FloatSeries{{Name: name, Data: []points.Point{{Timestamp: ts, Value: math.Float64frombits(bits)}}}}
		reject, err := p.AppendPrometheus(ctx, "one", batch)
		if err != nil || (rejection == "" && reject != nil) ||
			(rejection != "" && (reject == nil || !strings.Contains(reject.Error(), rejection))) {
			t.Fatalf("write(%d, %x) rejected=%v err=%v, want %q", ts, bits, reject, err, rejection)
		}
	}
	type scalar struct {
		ts   int64
		bits uint64
	}
	check := func(p *PrometheusStore, want []scalar) {
		t.Helper()
		req := prom.SelectRequest{Tenant: "one", Start: 0, End: 100001,
			Matchers: []prom.Matcher{{Name: "__name__", Value: "metric", Type: "="}}}
		series, err := p.Reader().Select(ctx, req)
		if err != nil || len(series) != 1 {
			t.Fatalf("select returned %d series: %v", len(series), err)
		}
		got := []scalar{}
		for _, sample := range series[0].Samples {
			got = append(got, scalar{sample.Timestamp, math.Float64bits(sample.Value)})
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("read got %#v, want %#v", got, want)
		}
		req.Tenant = "two"
		if rows, err := p.Reader().Select(ctx, req); len(rows) != 0 || err != nil {
			t.Fatalf("cross-tenant select returned %v, %v", rows, err)
		}
	}

	write(p, 100000, stale, "")
	write(p, 100000, stale, "")
	write(p, 100000, 0, "sample-duplicate-timestamp")
	write(p, 90000, 1<<63, "")
	write(p, 90000, 0, "") // The donor ignores a repeated OOO timestamp.
	write(p, 39999, 0, "sample-timestamp-too-old")
	want := []scalar{{90000, 1 << 63}, {100000, stale}}
	check(p, want)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p = open()
	check(p, want) // Closed owner wrote a packed part.
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}

	// Leave just the committed journal and a truncated, unpublished tail,
	// as after a process died before publishing its seal and next commit.
	if err := os.RemoveAll(p.parts); err != nil {
		t.Fatal(err)
	}
	tail := filepath.Join(p.journal, promSequence("request", 3)+".tmp")
	if err := os.WriteFile(tail, []byte("GCPW"), 0600); err != nil {
		t.Fatal(err)
	}
	p = open()
	if _, err := os.Stat(tail); !os.IsNotExist(err) {
		t.Fatalf("unpublished tail survived recovery: %v", err)
	}
	check(p, want)
	write(p, 100001, 0x7ff800000000003a, "")
	want = append(want, scalar{100001, 0x7ff800000000003a})
	check(p, want)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}

	// Corruption in a published request can cover ACKed values. Fail closed
	// even when the corresponding seal still exists.
	file := filepath.Join(p.journal, promSequence("request", 3))
	raw, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 1
	if err := os.WriteFile(file, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if reopened, err := OpenPrometheusStore(ctx, cfg); err == nil || !strings.Contains(err.Error(), "checksum") {
		if reopened != nil {
			_ = reopened.Close()
		}
		t.Fatalf("committed corruption must fail recovery: %v", err)
	}
}
