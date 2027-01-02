package v2daemon

import (
	"context"
	"errors"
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
	"golang.org/x/sys/unix"
)

// spec: Closing the Prometheus owner releases its root lock while 1 duplicate descriptor is still open.
func TestPerfPrometheusOwnerCloseReleasesRootWithDuplicateFD(t *testing.T) {
	cfg := PrometheusConfig{Path: t.TempDir()}
	owner, err := OpenPrometheusStore(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Close() })

	// A child between fork and exec can still refer to the same open file
	// description. Hold a duplicate to exercise that state without timing.
	duplicate, err := unix.FcntlInt(owner.root.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = unix.Close(duplicate) })

	if other, err := OpenPrometheusStore(t.Context(), cfg); !errors.Is(err, unix.EWOULDBLOCK) {
		if other != nil {
			_ = other.Close()
		}
		t.Fatalf("opening while the owner is active: got %v, want EWOULDBLOCK", err)
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := OpenPrometheusStore(t.Context(), cfg)
	if err != nil {
		t.Fatalf("opening after owner close with a duplicate descriptor: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
}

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
		batch := []prom.WriteSeries{{Name: name, Data: []points.Point{{Timestamp: ts, Value: math.Float64frombits(bits)}}}}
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
	staged := filepath.Join(p.parts, promSequence("seal", 2)+".tmp")
	if err := os.MkdirAll(filepath.Join(staged, "part"), 0700); err != nil {
		t.Fatal(err)
	}
	p = open()
	for _, path := range []string{tail, staged} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("unpublished state survived recovery at %s: %v", path, err)
		}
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

func TestPrometheusRecoverySealsBoundedTail(t *testing.T) {
	const groupCount, groupRows = 17, 1024
	cfg := PrometheusConfig{
		Path: t.TempDir(), SealInterval: time.Hour, SealMaxRows: 2 * groupRows,
		Reader: prompart.ReaderOptions{BlocksCacheBytes: 1 << 20},
	}
	p, err := OpenPrometheusStore(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	z, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	enc := promJournalEncoder{zstd: z}
	var writer inputlog.RequestGroupWriter
	name := string(prom.AppendValidatedName(nil, "one", "metric", nil))
	var want []points.Point
	for group := uint64(0); group < groupCount; group++ {
		data := make([]points.Point, groupRows)
		for i := range data {
			ts := int64(group)*int64(len(data)) + int64(i)
			data[i] = points.Point{Timestamp: ts, Value: math.Float64frombits(uint64(ts) | 1<<63)}
		}
		want = append(want, data...)
		raw, err := enc.encode(promRequest{tenant: "one", batch: []prom.WriteSeries{{Name: name, Data: data}}})
		if err != nil {
			t.Fatal(err)
		}
		first := group + 1
		if err := writer.Write(filepath.Join(p.journal, promSequence("request", first)), first, [][]byte{raw}); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}

	p, err = OpenPrometheusStore(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Close(); err != nil {
			t.Error(err)
		}
	})
	if p.sequence != groupCount || p.sealed != groupCount-1 || p.rows != groupRows || p.pendingBlocks != 1 {
		t.Fatalf("unexpected recovery frontier seq=%d sealed=%d rows=%d heads=%d", p.sequence, p.sealed, p.rows, p.pendingBlocks)
	}
	req := prom.SelectRequest{Tenant: "one", Start: 0, End: groupCount * groupRows,
		Matchers: []prom.Matcher{{Name: "__name__", Value: "metric", Type: "="}}}
	rows, err := p.Reader().Select(t.Context(), req)
	if err != nil || len(rows) != 1 || len(rows[0].Samples) != len(want) {
		t.Fatalf("recovered query returned %d rows: %v", len(rows), err)
	}
	for i, got := range rows[0].Samples {
		if got.Timestamp != want[i].Timestamp || math.Float64bits(got.Value) != math.Float64bits(want[i].Value) {
			t.Fatalf("recovered sample %d differs: %#v != %#v", i, got, want[i])
		}
	}
	last := want[len(want)-1]
	last.Value = 1
	reject, err := p.AppendPrometheus(t.Context(), "one", []prom.WriteSeries{{Name: name, Data: []points.Point{last}}})
	if err != nil || reject == nil || !strings.Contains(reject.Error(), "sample-duplicate-timestamp") {
		t.Fatalf("recovered admission frontier rejected=%v err=%v", reject, err)
	}
}
