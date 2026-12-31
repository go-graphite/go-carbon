//go:build linux || darwin

package prompart

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
)

func TestSelectSerialParallelBytes(t *testing.T) {
	previous := runtime.GOMAXPROCS(4)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	series := make([]testSeries, minParallelSelectRows+128)
	for i := range series {
		series[i] = testSeries{
			labels: []prom.Label{
				{Name: prom.NameLabel, Value: "example_temperature"},
				{Name: "id", Value: fmt.Sprintf("%04d-%s", i, strings.Repeat("x", 80))},
				{Name: "optional", Value: []string{"", "set"}[i%2]},
			},
			times: [][]int64{{0, 3, 5, 7}},
		}
	}
	source := writeSourceBlockID(t, ulid.ULID{15: 1}, blockBounds{0, 8}, series, nil)
	report, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: source, Tenant: testTenant, Root: t.TempDir(), BatchSeries: 384, PartBytes: DefaultPartBytes,
		PrepareIndexImages: true, BuildSparseIndex: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	options := ReaderOptions{
		UseImportedIndexes: true, SparseIndexMinAge: time.Hour,
		PostingsCacheBytes: 32 << 10, BlocksCacheBytes: 1 << 20,
	}
	baseline := openTestReader(t, report.Inventory, options)
	options.RowReadBytes, options.LabelResidentBytes = 128<<10, 4<<20
	serial := openTestReader(t, report.Inventory, options)
	options.SelectWorkers = 3
	parallel := openTestReader(t, report.Inventory, options)
	for _, matcher := range []prom.Matcher{
		{Name: prom.NameLabel, Type: "=", Value: "example_temperature"},
		{Name: prom.NameLabel, Type: "=~", Value: "example_.+"},
	} {
		req := prom.SelectRequest{Tenant: testTenant, Start: 1, End: 6, Matchers: []prom.Matcher{matcher}}
		plan, err := planSelect(t.Context(), req, nil)
		if err != nil || !hasParallelSelectWork(parallel.blocks[0].parts, plan) {
			t.Fatalf("fixture did not qualify for parallel scan: %v", err)
		}
		for _, reader := range []*Reader{serial, parallel} {
			checkSparseParity(t, reader, baseline, req)
		}
		req.Matchers = append(req.Matchers,
			prom.Matcher{Name: "optional", Type: "!=", Value: ""},
			prom.Matcher{Name: "absent", Type: "=", Value: ""})
		checkSparseParity(t, parallel, baseline, req)
		limits := prom.QueryLimits{MaxFetchedSeries: 1, MaxFetchedChunks: 1, MaxSamples: 1}
		_, want := baseline.SelectWithLimits(t.Context(), req, limits)
		_, got := parallel.SelectWithLimits(t.Context(), req, limits)
		if want == nil || got == nil || got.Error() != want.Error() {
			t.Fatalf("limit result was %v, want %v", got, want)
		}
	}
}

func TestMappedIndexResidentLabelHandoff(t *testing.T) {
	report, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: importFixture(t), Tenant: testTenant, Root: t.TempDir(), BatchSeries: 1,
		PartBytes: DefaultPartBytes, PrepareIndexImages: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	page := int64(os.Getpagesize())
	options := ReaderOptions{UseImportedIndexes: true, LabelResidentBytes: page}
	reader := openTestReader(t, report.Inventory, options)
	var retained int
	var resident *mappedIndex
	for _, part := range reader.blocks[0].parts {
		if part.mapped.releaseLabels != nil {
			retained++
			resident = part.mapped
		}
	}
	if retained != 1 {
		t.Fatalf("a one-page budget retained %d parts", retained)
	}
	// The copied bytes match the verified symbol sections. Their offsets
	// are separated by the intervening chunk-end section in the image.
	manifest := readBatchFixture(t, report.Inventory)
	for _, p := range manifest.Parts {
		digest, err := p.digest()
		if err != nil {
			t.Fatal(err)
		}
		f, err := os.Open(filepath.Join(report.Inventory, p.name(), indexImageName(digest)))
		if err != nil {
			t.Fatal(err)
		}
		identity, err := identifyIndexFile(f)
		if err != nil {
			f.Close()
			t.Fatal(err)
		}
		file, err := os.ReadFile(f.Name())
		if err != nil {
			f.Close()
			t.Fatal(err)
		}
		sections, err := parseIndexSections(file, digest)
		if err != nil {
			f.Close()
			t.Fatal(err)
		}
		wrong := identity
		wrong.Inode++
		if _, err := readImmutableLabelSections(t.Context(), f, wrong, sections); !errors.Is(err, errIndexImage) {
			f.Close()
			t.Fatalf("wrong inode identity accepted: %v", err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := readImmutableLabelSections(ctx, f, identity, sections); !errors.Is(err, context.Canceled) {
			f.Close()
			t.Fatalf("canceled read returned %v", err)
		}
		f.Close()
	}
	baseline := openTestReader(t, report.Inventory, ReaderOptions{UseImportedIndexes: true})
	req := prom.SelectRequest{Tenant: testTenant, Start: -10, End: 19}
	want := selectImageResponse(t, baseline, req)
	out, err := reader.Select(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if resident.releaseLabels != nil || resident.symbols != nil {
		t.Fatal("close did not clear the resident mapping")
	}
	var encoded bytes.Buffer
	if err := prom.WriteSelectResponse(t.Context(), &encoded, out); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(encoded.Bytes(), want) {
		t.Fatal("returned labels changed after closing the mapped reader")
	}
}

func TestSparseIndexCompactLabelScratchOwnership(t *testing.T) {
	var scratch sourceRowKeyScratch
	builder := labels.NewScratchBuilder(2)
	check := func(name string, fill byte) {
		t.Helper()
		value := strings.Repeat(string(fill), 300)
		key := appendSourceRowKey(nil, []prom.Label{{Name: "name", Value: name}, {Name: "value", Value: value}})
		if err := scratch.read(bytes.NewReader(key)); err != nil {
			t.Fatal(err)
		}
	}
	check("first", 'x')
	first := scratch.labels(&builder)
	check("other", 'y')
	if first.Get("name") != "first" || first.Get("value") != strings.Repeat("x", 300) {
		t.Fatal("promoted labels still reference overwritten scratch")
	}
	for _, bad := range [][]prom.Label{
		{{Name: "name", Value: "left"}, {Name: "name", Value: "right"}},
		{{Name: "z", Value: "left"}, {Name: "a", Value: "right"}},
		{{Name: "name", Value: "\xff"}},
	} {
		key := appendSourceRowKey(nil, bad)
		if _, err := readSourceRowKey(bytes.NewReader(key)); err == nil {
			t.Fatal("legacy reader accepted invalid input")
		}
		if err := scratch.read(bytes.NewReader(key)); err == nil {
			t.Fatal("compact reader accepted invalid input")
		}
	}
}

func TestSparseIndexBufferedLabelKeys(t *testing.T) {
	var scratch sourceRowKeyScratch
	builder := labels.NewScratchBuilder(2)
	for _, size := range []int{8, 320, 5000} {
		first := []prom.Label{{Name: "metric", Value: "réseau"}, {Name: "pod", Value: strings.Repeat("x", size)}}
		second := []prom.Label{{Name: "metric", Value: "other"}, {Name: "pod", Value: strings.Repeat("y", size)}}
		data := appendSourceRowKey(appendSourceRowKey(nil, first), second)
		local := bytes.NewReader(data)
		buffered := bufio.NewReaderSize(bytes.NewReader(data), 512)
		var retained []labels.Labels
		for range 2 {
			want, err := readSourceRowKey(local)
			if err != nil {
				t.Fatal(err)
			}
			if err := scratch.readBuffered(buffered); err != nil {
				t.Fatal(err)
			}
			got := scratch.labels(&builder)
			if !labels.Equal(got, want) {
				t.Fatalf("buffered key = %v, want %v", got, want)
			}
			retained = append(retained, got)
		}
		if retained[0].Get("metric") != first[0].Value || retained[0].Get("pod") != first[1].Value {
			t.Fatal("labels changed when the buffer was refilled")
		}
	}
	for _, bad := range [][]byte{
		appendSourceRowKey(nil, []prom.Label{{Name: "x", Value: "\xff"}}),
		appendSourceRowKey(nil, []prom.Label{{Name: "x"}, {Name: "x"}}),
		{1, 1, 'x', 2, 'y'},
	} {
		_, want := readSourceRowKey(bytes.NewReader(bad))
		got := scratch.readBuffered(bufio.NewReader(bytes.NewReader(bad)))
		if got == nil || want == nil || got.Error() != want.Error() {
			t.Fatalf("malformed key = %v, want %v", got, want)
		}
	}
}
