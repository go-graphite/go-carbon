package prompart

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

func exportS3Fixture(t *testing.T, inventory string) s3Fixture {
	t.Helper()
	dest := filepath.Join(t.TempDir(), "publication")
	pin, err := ExportS3Publication(t.Context(), inventory, dest, testS3Shard)
	if err != nil {
		t.Fatal(err)
	}
	f := s3Fixture{shard: testS3Shard, pin: pin, objects: make(map[string][]byte), keys: make(map[string]string)}
	err = fs.WalkDir(os.DirFS(dest), ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		f.objects[path] = mustRead(t, filepath.Join(dest, filepath.FromSlash(path)))
		for kind, name := range map[string]string{
			"manifest": manifestName, "descriptor": descriptorName, "frames": s3FrameTableName,
			"index": indexName, "data": dataName,
		} {
			if strings.Contains(path, "/"+kind+"/") && f.keys[name] == "" {
				f.keys[name] = path
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

// spec: Opening a Prometheus S3 publication with a verified frame table makes 0 whole-object GETs for its index and data.
func TestPerfS3FrameTableOpenAndSelectParity(t *testing.T) {
	t.Parallel()

	inventory := frameSpanningInventory(t, 1)
	legacy := publishS3Fixture(t, testS3Shard, inventory)
	compact := exportS3Fixture(t, inventory)
	local := openTestReader(t, inventory, ReaderOptions{})
	if compact.pin == legacy.pin {
		t.Fatal("publication pin did not change")
	}
	for name, fixture := range map[string]s3Fixture{"legacy": legacy, "table": compact} {
		t.Run(name, func(t *testing.T) {
			var fullIndex, fullData, rangedIndex, rangedData atomic.Int64
			cfg := fixture.endpoint(t, func(_ http.ResponseWriter, r *http.Request, key string, _ []byte) bool {
				ranged := r.Header.Get("Range") != ""
				switch {
				case strings.Contains(key, "/index/") && ranged:
					rangedIndex.Add(1)
				case strings.Contains(key, "/data/") && ranged:
					rangedData.Add(1)
				case strings.Contains(key, "/index/"):
					fullIndex.Add(1)
				case strings.Contains(key, "/data/"):
					fullData.Add(1)
				}
				return false
			})
			r, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			var expected uint64
			for key, object := range fixture.objects {
				if name == "legacy" || (!strings.Contains(key, "/index/") && !strings.Contains(key, "/data/")) {
					expected += uint64(len(object))
				}
			}
			if got := r.S3StartupBytesHashed(); got != expected {
				t.Fatalf("open read and hashed %d bytes, want %d", got, expected)
			}
			if name == "table" && (fullIndex.Load() != 0 || fullData.Load() != 0) {
				t.Fatal("table open fetched a canonical object")
			}
			req := prom.SelectRequest{Tenant: testTenant, Start: 11, End: 5888,
				Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "beta", Type: "="}}}
			checkSparseParity(t, r, local, req)
			if name == "table" && (rangedIndex.Load() == 0 || rangedData.Load() == 0 || fullIndex.Load() != 0) {
				t.Fatal("table-backed exact metric query did not use only verified ranges")
			}
			req.Matchers = append(req.Matchers, prom.Matcher{Name: "optional", Value: "", Type: "="})
			checkSparseParity(t, r, local, req)
			req.Matchers[0] = prom.Matcher{Name: prom.NameLabel, Value: "alpha|gamma", Type: "=~"}
			checkSparseParity(t, r, local, req)
			req.Matchers = nil
			checkSparseParity(t, r, local, req)
			if name == "table" && (fullIndex.Load() != 0 || fullData.Load() != 0) {
				t.Fatal("non-exact matchers should still use verified ranges")
			}
		})
	}
}

func TestS3FrameTableCompactSource(t *testing.T) {
	report, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: importFixture(t), Root: t.TempDir(), Tenant: testTenant,
		BatchSeries: DefaultBatchSeries, PartBytes: DefaultPartBytes, SourceDataFormat: SourceDataCompact,
	})
	if err != nil {
		t.Fatal(err)
	}
	fixture := exportS3Fixture(t, report.Inventory)
	req := prom.SelectRequest{Tenant: testTenant, Start: -10, End: 10,
		Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "alpha", Type: "="}}}
	local := openTestReader(t, report.Inventory, ReaderOptions{})
	remote, err := OpenS3Reader(t.Context(), fixture.endpoint(t, nil), ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer remote.Close()
	checkSparseParity(t, remote, local, req)
	checkS3FrameTableCorruption(t, fixture, req, dataName)
}

func TestS3FrameTableRejectsCorruptObjects(t *testing.T) {
	t.Parallel()
	fixture := exportS3Fixture(t, frameSpanningInventory(t, 1))
	req := prom.SelectRequest{Tenant: testTenant, Start: 11, End: 5888,
		Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "beta", Type: "="}}}
	checkS3FrameTableCorruption(t, fixture, req, s3FrameTableName, "missing table", indexName, dataName)
}

func checkS3FrameTableCorruption(t *testing.T, fixture s3Fixture, req prom.SelectRequest, names ...string) {
	t.Helper()
	for _, name := range names {
		t.Run(name, func(t *testing.T) {
			cfg := fixture.endpoint(t, func(w http.ResponseWriter, r *http.Request, key string, b []byte) bool {
				kind := name
				if name == "missing table" {
					kind = s3FrameTableName
				}
				switch kind {
				case indexName:
					if !strings.Contains(key, "/index/") {
						return false
					}
				case dataName:
					if !strings.Contains(key, "/data/") {
						return false
					}
				default:
					if key != fixture.keys[kind] {
						return false
					}
				}
				if name == "missing table" {
					http.NotFound(w, r)
					return true
				}
				bad := bytes.Clone(b)
				start := 0
				if r.Header.Get("Range") != "" {
					if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-", &start); err != nil {
						t.Errorf("parse range: %v", err)
						return false
					}
				}
				bad[start] ^= 0x80
				http.ServeContent(w, r, key, time.Time{}, bytes.NewReader(bad))
				return true
			})
			cfg.QueryReadWorkers = 2
			reader, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
			if name == s3FrameTableName || name == "missing table" {
				want := ErrS3Corrupt
				if name == "missing table" {
					want = ErrS3Incomplete
				}
				if reader != nil || !errors.Is(err, want) {
					t.Fatalf("open returned reader=%v err=%v, want %v", reader != nil, err, want)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Close()
			rows, err := reader.Select(t.Context(), req)
			if rows != nil || !errors.Is(err, ErrS3Corrupt) {
				t.Fatalf("corrupt frame returned %d rows, %v", len(rows), err)
			}
		})
	}
}

func TestExportS3RejectsUnverifiedCanonicalFile(t *testing.T) {
	inventory := runBatchFixture(t, importFixture(t), 1, DefaultPartBytes).Inventory
	parts := readBatchFixture(t, inventory).Parts
	file := filepath.Join(inventory, parts[0].name(), dataName)
	raw := mustRead(t, file)
	raw[len(raw)-1] ^= 1
	if err := os.WriteFile(file, raw, 0600); err != nil {
		t.Fatal(err)
	}
	parent := t.TempDir()
	dest := filepath.Join(parent, "publication")
	if pin, err := ExportS3Publication(t.Context(), inventory, dest, testS3Shard); err == nil || pin != "" {
		t.Fatalf("corrupt import produced pin %q and error %v", pin, err)
	}
	if children, err := os.ReadDir(parent); err != nil || len(children) != 0 {
		t.Fatalf("corrupt import left a partial publication: %v, %v", children, err)
	}
}

func TestExportS3CanonicalBytesUnchanged(t *testing.T) {
	inventory := runBatchFixture(t, importFixture(t), 2, DefaultPartBytes).Inventory
	legacy, compact := publishS3Fixture(t, testS3Shard, inventory), exportS3Fixture(t, inventory)
	var dataObjects int
	for key, want := range legacy.objects {
		if strings.Contains(key, "/index/") || strings.Contains(key, "/data/") {
			dataObjects++
			if !reflect.DeepEqual(compact.objects[key], want) {
				t.Fatalf("export rewrote canonical object %q", key)
			}
		}
	}
	if dataObjects == 0 {
		t.Fatal("fixture has no canonical objects")
	}
}

// spec: A sealed Prometheus Select makes 0 index range GETs for predicates excluded by the publication directory.
func TestPerfS3FrameTablePrunesAndCachesMatchingRows(t *testing.T) {
	t.Parallel()

	series := make([]testSeries, 512)
	for i := range series {
		group := "left"
		if i >= len(series)/2 {
			group = "right"
		}
		series[i] = testSeries{
			labels: []prom.Label{
				{Name: prom.NameLabel, Value: "metric"},
				{Name: "group", Value: group},
				{Name: "row", Value: fmt.Sprintf("exported-%04d-%s", i, strings.Repeat("x", 384))},
				{Name: "zone", Value: fmt.Sprintf("zone-%d", i%8)},
			},
			times: [][]int64{{0, 7}},
		}
	}
	inventory := runBatchFixture(t, writeSourceBlock(t, blockBounds{0, 8}, series, nil), len(series), DefaultPartBytes).Inventory
	fixture := exportS3Fixture(t, inventory)
	var indexReads atomic.Int64
	cfg := fixture.endpoint(t, func(_ http.ResponseWriter, _ *http.Request, key string, _ []byte) bool {
		if strings.Contains(key, "/index/") {
			indexReads.Add(1)
		}
		return false
	})
	const budget = 32 << 10
	r, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{PostingsCacheBytes: budget})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	local := openTestReader(t, inventory, ReaderOptions{})
	if dir := r.blocks[0].parts[0].sparse.directory; !dir.filtered || len(dir.postings["metric"]) < 2 {
		t.Fatal("expected more than one authenticated group")
	}
	req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 7,
		Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "metric", Type: "="},
			{Name: "group", Value: "missing", Type: "="}}}
	checkSparseParity(t, r, local, req)
	if indexReads.Load() != 0 {
		t.Fatal("a group that cannot match fetched an index range")
	}
	for _, matcher := range []prom.Matcher{
		{Name: "row", Value: "excluded-.*", Type: "=~"},
		{Name: "zone", Value: "zone-9", Type: "="},
	} {
		req.Matchers[1] = matcher
		checkSparseParity(t, r, local, req)
		if indexReads.Load() != 0 {
			t.Fatalf("an absent %s value fetched an index range", matcher.Name)
		}
	}
	// The label-only and discovery routes reuse the same row postings.
	req.Matchers[1] = prom.Matcher{Name: "group", Value: "left|right", Type: "=~"}
	req.Matchers = append(req.Matchers, prom.Matcher{Name: "row", Value: "exported-000[01].*", Type: "=~"})
	checkSparseParity(t, r, local, req)
	req.Matchers = req.Matchers[:2]
	req.Matchers = append(req.Matchers, prom.Matcher{Name: "row", Value: series[0].labels[2].Value, Type: "="})
	checkSparseParity(t, r, local, req)
	if indexReads.Load() == 0 {
		t.Fatal("the matching row was not fetched")
	}
	beforeFrames := r.indexCache.sparseFrames.snapshot()
	beforePostings := r.caches.postings.snapshot()
	req.Matchers[0], req.Matchers[2] = req.Matchers[2], req.Matchers[0]
	checkSparseParity(t, r, local, req)
	if got := r.indexCache.sparseFrames.snapshot(); got != beforeFrames {
		t.Fatalf("warm selector revisited the decoded index frames: %+v → %+v", beforeFrames, got)
	}
	if got := r.caches.postings.snapshot(); got.hits <= beforePostings.hits || got.bytes > budget {
		t.Fatalf("warm sparse postings did not reuse the bounded cache: %+v → %+v", beforePostings, got)
	}
	for i := range 64 {
		req.Matchers[0].Value = series[i].labels[2].Value
		checkSparseParity(t, r, local, req)
	}
	if got := r.caches.postings.snapshot().bytes; got > budget {
		t.Fatalf("postings retain %d bytes, over budget %d", got, budget)
	}
}

func TestS3FrameTableBatchesLargeMatchedSets(t *testing.T) {
	t.Parallel()

	singleSample := floatChunk(t, chunkenc.NewXORChunk(), pointBits{Timestamp: 0, Bits: 0})
	series := make([]testSeries, maxSparseRows+1)
	for i := range series {
		series[i] = testSeries{
			labels: []prom.Label{
				{Name: prom.NameLabel, Value: "metric"},
				{Name: "row", Value: fmt.Sprintf("%05d", i)},
			},
		}
	}
	// The row budget test needs all rows, but it does not need chunk
	// segment rollovers or distinct encodings of the identical sample.
	source := writeSourceBlockIn(t, t.TempDir(), testBlockID, blockBounds{0, 8}, series, nil, singleSample)
	inventory := runBatchFixture(t, source, len(series), DefaultPartBytes).Inventory
	fixture := exportS3Fixture(t, inventory)
	reader, err := OpenS3Reader(t.Context(), fixture.endpoint(t, nil), ReaderOptions{PostingsCacheBytes: 32 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if len(reader.blocks[0].parts) != 1 {
		t.Fatal("the fixture must cross the row budget within a single part")
	}
	req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 7}
	rows, err := reader.Select(t.Context(), req)
	if err != nil || len(rows) != len(series) {
		t.Fatalf("select returned %d rows, %v; want %d rows", len(rows), err, len(series))
	}
	for i, row := range rows {
		if row.Labels.Len() != 2 || row.Labels.Get(prom.NameLabel) != "metric" || row.Labels.Get("row") != series[i].labels[1].Value {
			t.Fatalf("row %d: unexpected labels %v", i, row.Labels)
		}
		if len(row.Samples) != 1 || row.Samples[0].Timestamp != 0 || row.Samples[0].StartTimestamp != 0 ||
			math.Float64bits(row.Samples[0].Value) != 0 || row.Samples[0].Histogram != nil {
			t.Fatalf("row %d: unexpected samples %v", i, row.Samples)
		}
	}
	if got := reader.caches.postings.snapshot().bytes; got != 0 {
		t.Fatalf("cached a partial match set with %d bytes", got)
	}
	limits := prom.QueryLimits{MaxFetchedSeries: maxSparseRows}
	// The full sample comparison above verifies decoding. The second read
	// only needs membership to exercise the fetched-series limit.
	req.LabelsOnly = true
	got, err := reader.SelectWithLimits(t.Context(), req, limits)
	var limitErr *prom.QueryLimitError
	if got != nil || !errors.As(err, &limitErr) || limitErr.Reason != prom.FetchedSeriesLimit || limitErr.Limit != maxSparseRows {
		t.Fatalf("limit across batches: got %d rows and %v, want fetched-series limit %d", len(got), err, maxSparseRows)
	}
}
