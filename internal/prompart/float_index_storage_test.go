package prompart

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/labels"
)

const mappedTestTenant = "tenant"

func TestFloatIndexMapping(t *testing.T) {
	part := newFloatHeadPart(4)
	wide := []string{"__name__", "b", "id", "3"}
	for i := range 98 {
		wide = append(wide, fmt.Sprintf("label%02d", i), "repeated")
	}
	part.keys = append(part.keys,
		labels.FromStrings("__name__", "a", "id", "0", "zone", ""),
		labels.FromStrings("__name__", "a", "id", "1", "zone", "repeated"),
		labels.FromStrings("__name__", "b", "id", "2"),
		labels.FromStrings(wide...),
	)
	short := []points.Point{{Timestamp: 12, Value: 7}}
	long := make([]points.Point, ownerSingleChunkSamples+1)
	for i := range long {
		long[i] = points.Point{Timestamp: int64(12 + i), Value: float64(i)}
	}
	part.live = append(part.live, short, long, short, short)
	for _, data := range part.live {
		part.runs = append(part.runs, floatHeadRun(data))
	}

	root := t.TempDir()
	path := filepath.Join(root, "seal")
	id := v2part.PartID{1}
	ctx := t.Context()
	before := MappedFloatIndexBytes()
	seal := publishIndexTestSeal(t, path, id, part)
	mapped := &seal.blocks[0].parts[0]
	installed := false
	defer func() {
		if !installed {
			_ = seal.Close()
		}
	}()
	if mapped.floatIndex == nil {
		t.Skip("anonymous mapping unavailable")
	}
	if got := MappedFloatIndexBytes() - before; got != floatIndexPageBytes(len(mapped.floatIndex.raw)) {
		t.Fatalf("mapped charge = %d", got)
	}
	heap := openHeapTestPart(t, path, id, mapped.desc)
	heapReader := NewFloatReader(ReaderOptions{PostingsCacheBytes: 1 << 20})
	heapReader.InstallFloatSeal(FloatSeal{blocks: []sealedBlock{floatSealReadBlock(heap, seal.labelBounds)}}, 0)
	defer heapReader.Close()
	if heap.mapFloatIndexWith(func(int) []byte { return nil }) {
		t.Fatal("index mapping without storage")
	}
	checkMappedIndex(t, mapped, &heap)
	checkDenseMappedIndex(t, part.keys)

	checkpoints := filepath.Join(root, "indexes")
	if err := os.Mkdir(checkpoints, 0700); err != nil {
		t.Fatal(err)
	}
	if err := WriteFloatSealIndexes(ctx, checkpoints, seal, false); err != nil {
		t.Fatal(err)
	}
	req := prom.SelectRequest{Tenant: mappedTestTenant, Start: 12, End: 50}
	for _, restart := range []string{"live", "eager", "checkpoint", "rebuild"} {
		t.Run(restart, func(t *testing.T) {
			active := seal
			var err error
			switch restart {
			case "eager":
				active, err = OpenFloatSeal(ctx, path, id, 1, 1, true)
			case "checkpoint":
				active, err = OpenCheckpointFloatSeal(ctx, path, checkpoints, id, 1, 1, true)
			case "rebuild":
				active, err = OpenCompactCheckpointFloatSeal(ctx, path, filepath.Join(root, "missing"), id, 1, 1, true)
			}
			if err != nil {
				t.Fatal(err)
			}
			reader := NewFloatReader(ReaderOptions{PostingsCacheBytes: 1 << 20})
			reader.InstallFloatSeal(active, 0)
			if restart == "live" {
				installed = true
			}
			t.Cleanup(func() { _ = reader.Close() })
			for _, matcher := range [][]prom.Matcher{
				{{Name: "__name__", Type: "=", Value: "a"}},
				{{Name: "__name__", Type: "=~", Value: "a|b"}, {Name: "zone", Type: "=", Value: ""}},
				{{Name: "id", Type: "!=", Value: "1"}},
			} {
				req.Matchers = matcher
				got, err := reader.Select(ctx, req)
				want, heapErr := heapReader.Select(ctx, req)
				if err != nil || heapErr != nil || !equalFloatIndexSelect(got, want) {
					t.Fatalf("Select %v = %v, %v, want %v, %v", matcher, got, err, want, heapErr)
				}
			}
			open := active.blocks[0].parts[0]
			if open.floatLazy != nil {
				lazy := open.floatLazy.opened
				if lazy == nil {
					t.Fatal("index was never opened")
				}
				membership := open.membership
				open = *lazy
				open.membership = membership
			}
			if open.floatIndex == nil {
				t.Fatal("opened index lacks a mapping")
			}
			checkMappedIndex(t, &open, &heap)
		})
	}
	if got := MappedFloatIndexBytes(); got != before {
		t.Fatalf("mapped bytes after closing readers = %d, want %d", got, before)
	}
}

func TestFloatIndexMappingWideSeal(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("seal with more than 65536 symbols")
	}
	// Four distinct values per row cross the 16-bit symbol boundary.
	// TestSizedSealQueryIndex covers the 131072-row boundary.
	const rows = 1<<14 + 1
	part := newFloatHeadPart(rows)
	data := []points.Point{{Timestamp: 12, Value: 7}}
	run := floatHeadRun(data)
	builder := labels.NewScratchBuilder(5)
	for i := range rows {
		builder.Reset()
		builder.Add("__name__", "metric")
		builder.Add("key", strconv.Itoa(i+100000))
		builder.Add("key2", strconv.Itoa(i+100000+rows))
		builder.Add("key3", strconv.Itoa(i+100000+2*rows))
		builder.Add("key4", strconv.Itoa(i+100000+3*rows))
		part.keys = append(part.keys, builder.Labels())
		part.live = append(part.live, data)
		part.runs = append(part.runs, run)
	}
	path := filepath.Join(t.TempDir(), "seal")
	id := v2part.PartID{1}
	seal := publishIndexTestSeal(t, path, id, part)
	reader, oracle := NewFloatReader(ReaderOptions{}), NewFloatReader(ReaderOptions{})
	reader.InstallFloatSeal(seal, 0)
	defer reader.Close()
	mapped := &seal.blocks[0].parts[0]
	if mapped.floatIndex == nil {
		t.Skip("anonymous mapping unavailable")
	}
	_, index := floatIndexParts(mapped.index)
	if index == nil || index.width != 3 {
		t.Fatal("expected a mapped index with three-byte symbol IDs")
	}
	heap := openHeapTestPart(t, path, id, mapped.desc)
	oracle.InstallFloatSeal(FloatSeal{blocks: []sealedBlock{floatSealReadBlock(heap, nil)}}, 0)
	defer oracle.Close()
	checkMappedIndex(t, mapped, &heap)
	req := prom.SelectRequest{Tenant: mappedTestTenant, Start: 12, End: 12,
		Matchers: []prom.Matcher{{Name: "key4", Type: "=", Value: strconv.Itoa(100000 + 4*rows - 1)}}}
	got, err := reader.Select(t.Context(), req)
	want, heapErr := oracle.Select(t.Context(), req)
	if err != nil || heapErr != nil || len(want) != 1 || !equalFloatIndexSelect(got, want) {
		t.Fatalf("Select = %v, %v, want %v, %v", got, err, want, heapErr)
	}
}

func TestFloatIndexMappingRetirement(t *testing.T) {
	part := newFloatHeadPart(1)
	data := []points.Point{{Timestamp: 12, Value: 7}}
	part.keys = append(part.keys, labels.FromStrings("__name__", "metric", "zone", "owned"))
	part.live = append(part.live, data)
	part.runs = append(part.runs, floatHeadRun(data))
	before := MappedFloatIndexBytes()
	seal := publishIndexTestSeal(t, filepath.Join(t.TempDir(), "seal"), v2part.PartID{1}, part)
	active := &seal.blocks[0].parts[0]
	if active.floatIndex == nil {
		_ = seal.Close()
		t.Skip("anonymous mapping unavailable")
	}
	reader := NewFloatReader(ReaderOptions{BlocksCacheBytes: 1 << 20})
	reader.InstallFloatSeal(seal, 0)
	t.Cleanup(func() { _ = reader.Close() })
	req := prom.SelectRequest{Tenant: mappedTestTenant, Start: 12, End: 12, Label: "zone"}
	names, err := reader.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
	if err != nil {
		t.Fatal(err)
	}
	series, err := reader.Select(t.Context(), req)
	if err != nil || len(series) != 1 {
		t.Fatalf("Select = %v, %v", series, err)
	}
	cardinality, err := reader.CardinalityLabels(t.Context(), req, 1)
	if err != nil || len(cardinality) != 1 {
		t.Fatalf("Cardinality = %v, %v", cardinality, err)
	}
	chunks, _, err := reader.SelectSourceChunks(t.Context(), req, prom.QueryLimits{}, 0)
	if err != nil || len(chunks) != 1 {
		t.Fatalf("SelectSourceChunks = %v, %v", chunks, err)
	}

	snapshot, _, err := reader.pinSelect(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	var workers sync.WaitGroup
	results := make(chan error, 4)
	for range cap(results) {
		workers.Go(func() {
			rows, err := reader.Select(t.Context(), req)
			if err == nil && len(rows) > 1 {
				err = fmt.Errorf("Select returned %d rows", len(rows))
			}
			results <- err
		})
	}
	retire := make(chan error, 1)
	go func() { retire <- reader.ExpireFloatParts(map[v2part.PartID]struct{}{active.desc.Part: {}}) }()
	pinned := &snapshot[0].parts[0]
	builder := labels.NewScratchBuilder(2)
	pinnedLabel := pinned.labelsAt(0, &builder)
	chargeWhilePinned := MappedFloatIndexBytes()
	reader.mu.RUnlock()

	if err := <-retire; err != nil {
		t.Fatal(err)
	}
	workers.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatal(err)
		}
	}
	if chargeWhilePinned <= before || MappedFloatIndexBytes() != before || active.floatIndex.raw != nil {
		t.Fatalf("mapping lifetime: before=%d pinned=%d retired=%d", before, chargeWhilePinned, MappedFloatIndexBytes())
	}
	if !slices.Equal(names, []string{"owned"}) {
		t.Fatalf("discovered label did not survive retirement: %v", names)
	}
	for _, ls := range []labels.Labels{pinnedLabel, series[0].Labels, cardinality[0], chunks[0].Labels} {
		if ls.Get("zone") != "owned" {
			t.Fatalf("response labels did not survive retirement: %v", ls)
		}
	}
}

func publishIndexTestSeal(t *testing.T, path string, id v2part.PartID, part sealedPart) FloatSeal {
	t.Helper()
	head := FloatHead{blocks: []floatBlock{{tenant: mappedTestTenant, part: part}}}
	seal, err := PublishFloatSeal(t.Context(), path, id, 1, 1, head, true)
	if err != nil {
		t.Fatal(err)
	}
	return seal
}

func openHeapTestPart(t *testing.T, path string, id v2part.PartID, desc partDescriptor) sealedPart {
	t.Helper()
	raw, err := desc.seal()
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(raw)
	name := hex.EncodeToString(digest[:])
	root, err := os.OpenRoot(path)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	manifest, _, err := readFloatSealManifest(root, id, 1, 1, floatIntakeStream)
	if err != nil {
		t.Fatal(err)
	}
	dir, err := root.OpenRoot(name)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	part, err := openFloatPart(t.Context(), dir, digest, manifest.Source, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	part.membership, err = readOwnerMembership(t.Context(), dir, desc, manifest.Membership[name])
	if err != nil {
		_ = part.data.Close()
		t.Fatal(err)
	}
	return part
}

func checkMappedIndex(t *testing.T, mapped, heap *sealedPart) {
	t.Helper()
	got, compact := floatIndexParts(mapped.index)
	want, heapCompact := floatIndexParts(heap.index)
	if !slices.Equal(mapped.runs, heap.runs) || !slices.Equal(mapped.membership.short, heap.membership.short) ||
		!slices.Equal(got.offsets, want.offsets) || !slices.Equal(got.pairs, want.pairs) ||
		got.symbolCount() != want.symbolCount() || got.metricCount() != want.metricCount() ||
		compact.width != heapCompact.width || compact.layoutCount() != heapCompact.layoutCount() ||
		!slices.Equal(compact.values, heapCompact.values) || !slices.Equal(compact.rowIDs, heapCompact.rowIDs) {
		t.Fatal("mapped index tables differ from the heap index")
	}
	for i := range want.symbolCount() {
		if got.symbolAt(uint32(i)) != want.symbolAt(uint32(i)) {
			t.Fatalf("symbol %d differs", i)
		}
	}
	for metric, postings := range want.metrics {
		if !slices.Equal(got.metricPostings(metric), postings) {
			t.Fatalf("postings differ for %q", metric)
		}
	}
	for i := range compact.layoutCount() {
		if !slices.Equal(compact.layoutAt(uint16(i)), heapCompact.layoutAt(uint16(i))) {
			t.Fatalf("layout %d differs", i)
		}
	}
	mappedLabels, heapLabels := labels.NewScratchBuilder(0), labels.NewScratchBuilder(0)
	for i := range heap.runs {
		if !slices.Equal(mapped.membership.chunkBounds(i), heap.membership.chunkBounds(i)) ||
			!labels.Equal(mapped.labelsAt(i, &mappedLabels), heap.labelsAt(i, &heapLabels)) {
			t.Fatalf("row %d differs", i)
		}
	}
}

func checkDenseMappedIndex(t *testing.T, keys []labels.Labels) {
	t.Helper()
	b := newQueryIndexBuilder()
	for _, key := range keys {
		if err := b.add(key); err != nil {
			t.Fatal(err)
		}
	}
	part := sealedPart{index: &b.index}
	if !part.mapFloatIndex() {
		t.Fatal("dense index mapping failed")
	}
	defer part.floatIndex.close()
	builder := labels.NewScratchBuilder(0)
	for i, key := range keys {
		if got := part.labelsAt(i, &builder); !labels.Equal(got, key) {
			t.Fatalf("dense row %d = %v, want %v", i, got, key)
		}
		got, want := map[string]struct{}{}, map[string]struct{}{}
		part.index.collectLabels(i, "", got)
		b.index.collectLabels(i, "", want)
		if !maps.Equal(got, want) {
			t.Fatalf("dense label names %d = %v, want %v", i, got, want)
		}
	}
}

func equalFloatIndexSelect(a, b []prom.SelectSeries) bool {
	return slices.EqualFunc(a, b, func(a, b prom.SelectSeries) bool {
		return labels.Equal(a.Labels, b.Labels) && reflect.DeepEqual(a.Samples, b.Samples)
	})
}

// Keep publishing a stable label set across generations. Every generation
// must retain its row data without retaining another heap label dictionary.
func TestFloatIndexMappingRepeatedSeries(t *testing.T) {
	t.Parallel()
	const seals = 16
	ctx := t.Context()
	root := t.TempDir()
	id := v2part.PartID{1}
	reader := NewFloatReader(ReaderOptions{PostingsCacheBytes: 1 << 20})
	t.Cleanup(func() { _ = reader.Close() })
	key := labels.FromStrings("__name__", "metric", "zone", "repeated")
	for i := uint64(1); i <= seals; i++ {
		data := []points.Point{{Timestamp: int64(i), Value: float64(i)}}
		part := newFloatHeadPart(1)
		part.keys = append(part.keys, key)
		part.live = append(part.live, data)
		part.runs = append(part.runs, floatHeadRun(data))
		head := FloatHead{blocks: []floatBlock{{tenant: mappedTestTenant, part: part}}}
		seal, err := PublishFloatSeal(ctx, filepath.Join(root, strconv.FormatUint(i, 10)), id, i, i, head, true)
		if err != nil {
			t.Fatal(err)
		}
		reader.InstallFloatSeal(seal, 0)
		mapped := seal.blocks[0].parts[0]
		if mapped.floatIndex == nil {
			t.Skip("anonymous mapping unavailable")
		}
		q, compact := floatIndexParts(mapped.index)
		if q == nil || compact == nil || len(q.symbolEnds) == 0 || q.symbols != nil || q.metrics != nil || compact.layouts != nil {
			t.Fatalf("seal %d retained heap index tables", i)
		}
	}
	got, err := reader.Select(ctx, prom.SelectRequest{Tenant: mappedTestTenant, Start: 1, End: seals,
		Matchers: []prom.Matcher{{Name: "zone", Type: "=", Value: "repeated"}}})
	if err != nil || len(got) != 1 || got[0].Labels.Get("zone") != "repeated" || len(got[0].Samples) != seals {
		t.Fatalf("read repeated series: %v, %v", got, err)
	}
	for i, sample := range got[0].Samples {
		if sample.Timestamp != int64(i+1) || sample.Value != float64(i+1) {
			t.Fatalf("sample %d: %+v", i, sample)
		}
	}
}
