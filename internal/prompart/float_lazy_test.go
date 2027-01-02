package prompart

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/labels"
)

// spec: Recovery warms 19 recent checkpoint indexes and opens 0 indexes outside the two-hour window in a fixture with 20 seals.
func TestPerfWarmRecentFloatSeals(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	ctx := t.Context()
	id := v2part.PartID{1}
	options := ReaderOptions{PostingsCacheBytes: 1 << 20}
	live, recovered := NewFloatReader(options), NewFloatReader(options)
	t.Cleanup(func() {
		if err := errors.Join(live.Close(), recovered.Close()); err != nil {
			t.Error(err)
		}
	})
	const generations = 20
	const recent = int64(3 * time.Hour / time.Millisecond)
	const cutoff = recent + generations - int64(2*time.Hour/time.Millisecond)
	const staleBits = 0x7ff0000000000002
	name := string(prom.AppendValidatedName(nil, "one", "metric", []prom.Label{{Name: "zone", Value: "é"}}))
	for i := range generations {
		timestamp := recent + int64(i)
		switch i {
		case 0:
			timestamp = cutoff
		case 1:
			timestamp = recent + generations
		case 2:
			timestamp = cutoff + 1
		}
		head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{"one": {
			{Name: name, Data: []points.Point{{Timestamp: timestamp, Value: math.Float64frombits(staleBits)}}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(root, strconv.Itoa(i))
		seq := uint64(i + 1)
		seal, err := PublishFloatSeal(ctx, path, id, seq, seq, head, true)
		if err != nil {
			t.Fatal(err)
		}
		live.InstallFloatSeal(seal, 0)
		seal, err = OpenCompactCheckpointFloatSeal(ctx, path, filepath.Join(root, "no-indexes"), id, seq, seq, true)
		if err != nil {
			t.Fatal(err)
		}
		recovered.InstallFloatSeal(seal, 0)
		verifyCanonicalFloatIndex(t, seal.blocks[0].parts[0])
	}
	serial := func(count int, open func(int)) {
		for i := range count {
			open(i)
		}
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := recovered.WarmRecentFloatSeals(canceled, serial); !errors.Is(err, context.Canceled) {
		t.Fatalf("warm canceled context: %v", err)
	}
	for i, block := range recovered.blocks {
		if block.parts[0].floatLazy.opened != nil {
			t.Fatalf("canceled warmup opened generation %d", i)
		}
	}
	order := []int{1}
	for i := generations - 1; i > 1; i-- {
		order = append(order, i)
	}
	if count, err := recovered.WarmRecentFloatSeals(ctx, func(count int, open func(int)) {
		if count != len(order) {
			t.Fatalf("warm-up scheduled %d parts, want %d", count, len(order))
		}
		for i, generation := range order {
			open(i)
			if recovered.blocks[generation].parts[0].floatLazy.opened == nil {
				t.Fatalf("warm-up job %d did not open generation %d", i, generation)
			}
		}
	}); count != generations-1 || err != nil {
		t.Fatalf("warm returned %d, %v", count, err)
	}
	if recovered.blocks[0].parts[0].floatLazy.opened != nil {
		t.Fatal("warm-up opened a seal outside the recent window")
	}

	req := prom.SelectRequest{Tenant: "one", Start: 0, End: recent + generations,
		Matchers: []prom.Matcher{{Name: prom.NameLabel, Type: "=", Value: "metric"}}}
	want, err := live.Select(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if len(want) != 1 || len(want[0].Samples) != generations {
		t.Fatalf("live read returned %v", want)
	}
	for range 2 {
		got, err := recovered.Select(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 1 || !labels.Equal(got[0].Labels, want[0].Labels) ||
			!slices.EqualFunc(got[0].Samples, want[0].Samples, func(a, b prom.SelectSample) bool {
				return a.Timestamp == b.Timestamp && math.Float64bits(a.Value) == math.Float64bits(b.Value)
			}) {
			t.Fatalf("recovered read returned %v, want %v", got, want)
		}
	}
}

func verifyCanonicalFloatIndex(t *testing.T, part sealedPart) {
	t.Helper()
	root, err := os.OpenRoot(part.floatLazy.dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	input := func() *partReader {
		p, err := openPart(root, part.floatLazy.digest)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := p.close(); err != nil {
				t.Error(err)
			}
		})
		return p
	}
	old := input()
	scan, err := decodeSealedRows(t.Context(), old, old.data.f, false)
	if err != nil {
		t.Fatal(err)
	}
	want := newQueryIndexBuilder()
	for _, key := range scan.keys {
		if err := want.add(key); err != nil {
			t.Fatal(err)
		}
	}
	direct := input()
	got, err := decodeSealedRows(t.Context(), direct, direct.data.f, true)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got.index, &want.index) || !reflect.DeepEqual(got.runs, scan.runs) {
		t.Fatal("direct index or sample runs differ from the decoded-label builder")
	}
}

func TestSelectDuringFloatSealWarmup(t *testing.T) {
	// Zstd pools decoders with channels created in the synctest bubble.
	// A separate test process keeps those decoders out of later tests.
	const childEnv = "GO_CARBON_TEST_FLOAT_SEAL_WARMUP_CHILD"
	if os.Getenv(childEnv) != "1" {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSelectDuringFloatSealWarmup$")
		cmd.Env = append(os.Environ(), childEnv+"=1",
			"GORACE="+strings.TrimSpace(os.Getenv("GORACE")+" atexit_sleep_ms=0"))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("warm-up test subprocess: %v\n%s", err, out)
		}
		return
	}
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		r := NewFloatReader(ReaderOptions{PostingsCacheBytes: 1 << 20})
		defer r.Close()
		name := string(prom.AppendValidatedName(nil, "one", "metric", nil))
		head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{"one": {
			{Name: name, Data: []points.Point{{Timestamp: 10, Value: 42}}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		root := t.TempDir()
		path := filepath.Join(root, "seal")
		id := v2part.PartID{1}
		live, err := PublishFloatSeal(ctx, path, id, 1, 1, head, true)
		if err != nil {
			t.Fatal(err)
		}
		if err := live.Close(); err != nil {
			t.Fatal(err)
		}
		seal, err := OpenCompactCheckpointFloatSeal(ctx, path, filepath.Join(root, "missing"), id, 1, 1, true)
		if err != nil {
			t.Fatal(err)
		}
		part := seal.blocks[0].parts[0].floatLazy
		r.InstallFloatSeal(seal, 0)
		// Hold the open until both warm-up and Select reach the same part.
		part.gate <- struct{}{}
		warmed := make(chan error, 1)
		go func() {
			_, err := r.WarmRecentFloatSeals(ctx, func(count int, open func(int)) {
				for i := range count {
					open(i)
				}
			})
			warmed <- err
		}()
		synctest.Wait()
		selected := make(chan error, 1)
		go func() {
			rows, err := r.Select(ctx, prom.SelectRequest{Tenant: "one", Start: 0, End: 20,
				Matchers: []prom.Matcher{{Name: prom.NameLabel, Type: "=", Value: "metric"}}})
			if err == nil && (len(rows) != 1 || len(rows[0].Samples) != 1 || rows[0].Samples[0].Value != 42) {
				err = errors.New("select returned a different sample during warm-up")
			}
			selected <- err
		}()
		synctest.Wait()
		select {
		case err := <-selected:
			t.Fatalf("select did not wait for the lazy view: %v", err)
		default:
		}
		<-part.gate
		if err := errors.Join(<-warmed, <-selected); err != nil {
			t.Fatal(err)
		}
	})
}

func TestCanonicalIndexBufferedKeys(t *testing.T) {
	// Test equal prefixes, byte-length order, UTF-8, and a field crossing
	// the read buffer. The original source decoder is the ordering oracle.
	keys := [][]prom.Label{
		{{Name: "__name__", Value: "metric"}, {Name: "zone"}},
		{{Name: "__name__", Value: "metric"}, {Name: "zone", Value: strings.Repeat("a", 64)}},
		{{Name: "__name__", Value: "metric"}, {Name: "zone", Value: "za"}},
		{{Name: "__name__", Value: "metric"}, {Name: "zone", Value: "é"}},
	}
	var raw []byte
	for _, key := range append(keys, keys[len(keys)-1]) {
		raw = appendSourceRowKey(raw, key)
	}
	oracle := bytes.NewReader(raw)
	in := bufio.NewReaderSize(bytes.NewReader(raw), 16)
	builder := newQueryIndexBuilder()
	var scratch sourceRowKeyScratch
	lb := labels.NewScratchBuilder(2)
	for i := range keys {
		if err := scratch.readBuffered(in); err != nil {
			t.Fatal(err)
		}
		if err := builder.addSourceRow(&scratch); err != nil {
			t.Fatal(err)
		}
		want, err := readSourceRowKey(oracle)
		if err != nil {
			t.Fatal(err)
		}
		if got := builder.index.labelsAt(i, &lb); !labels.Equal(got, want) {
			t.Fatalf("row %d: %v, want %v", i, got, want)
		}
	}
	if err := scratch.readBuffered(in); err != nil {
		t.Fatal(err)
	}
	if err := builder.addSourceRow(&scratch); err == nil {
		t.Fatal("duplicate key passed canonical order validation")
	}
}
