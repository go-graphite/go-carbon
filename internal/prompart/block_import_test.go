package prompart

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"math"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2root"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

func TestImportBatchSelectMatchesTSDB(t *testing.T) {
	src := importFixture(t)
	oracle := readTSDBOracle(t, src)
	got := runBatchFixture(t, src, 2, DefaultPartBytes)
	if got.Parts != 2 || got.SourceSeries != 3 || got.Series != 2 || got.Samples != 6 || got.Stale != 1 || got.SourceChunks != 4 {
		t.Fatalf("unexpected report: %+v", got)
	}
	m := readBatchFixture(t, got.Inventory)
	if m.Parts[0].inventorySpan != (inventorySpan{0, 2}) || m.Parts[1].inventorySpan != (inventorySpan{2, 3}) {
		t.Fatalf("wrong series cap boundaries: %+v", m.Parts)
	}
	if err := os.Rename(src, src+"-offline"); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name       string
		start, end int64
		matchers   []*labels.Matcher
	}{
		{name: "all", start: -10, end: 10},
		{name: "regexp", start: 0, end: 4, matchers: []*labels.Matcher{
			labels.MustNewMatcher(labels.MatchRegexp, prom.NameLabel, "alpha|gamma"),
		}},
		{name: "negative and absent label", start: -10, end: 10, matchers: []*labels.Matcher{
			labels.MustNewMatcher(labels.MatchNotEqual, prom.NameLabel, "gamma"),
			labels.MustNewMatcher(labels.MatchEqual, "optional", ""),
		}},
		{name: "tombstone", start: 7, end: 7},
		{name: "exclusive block end", start: 11, end: 11},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := readMergedOracle(t, tc.start, tc.end, tc.matchers, oracle)
			got, err := SelectInventory(t.Context(), got.Inventory, testTenant, tc.start, tc.end, tc.matchers...)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("select = %+v, %v, source = %+v", got, err, want)
			}
		})
	}
}

func TestImportBatchByteCap(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	series := make([]testSeries, 3)
	for i, name := range []string{"alpha", "beta", "gamma"} {
		points := make([]pointBits, 1024)
		for j := range points {
			points[j] = pointBits{int64(j), math.Float64bits(rng.Float64())}
		}
		series[i] = testSeries{
			labels: []prom.Label{{Name: prom.NameLabel, Value: name}},
			chunks: []chunks.Meta{floatChunk(t, chunkenc.NewXORChunk(), points...)},
		}
	}
	src := writeSourceBlock(t, blockBounds{0, 1024}, series, nil)
	onePerPart := runBatchFixture(t, src, 1, DefaultPartBytes)
	var capBytes uint64
	for _, p := range readBatchFixture(t, onePerPart.Inventory).Parts {
		capBytes = max(capBytes, p.Bytes)
	}
	got := runBatchFixture(t, src, len(series), capBytes)
	m := readBatchFixture(t, got.Inventory)
	if got.Parts != len(series) {
		t.Fatalf("wrong byte cap boundaries: %+v", m.Parts)
	}
	for i, p := range m.Parts {
		if p.inventorySpan != (inventorySpan{uint64(i), uint64(i + 1)}) || p.Bytes > capBytes {
			t.Fatalf("part %d violates the cap: %+v", i, p)
		}
	}
	if _, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: src, Root: t.TempDir(), Tenant: testTenant, BatchSeries: 3, PartBytes: 64,
	}); err == nil || !strings.Contains(err.Error(), "does not fit") {
		t.Fatalf("oversize source row: %v", err)
	}
}

func TestImportBatchResume(t *testing.T) {
	if root := os.Getenv("PROMPART_TEST_CRASH_ROOT"); root != "" {
		crashImport(t, root)
		return
	}
	src := importFixture(t)
	clean := runBatchFixture(t, src, 1, DefaultPartBytes)
	for _, mode := range []string{"between", "mid"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(ImportedRoot(root), filepath.Base(src))
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestImportBatchResume$")
			cmd.Env = append(os.Environ(), "PROMPART_TEST_CRASH_ROOT="+root,
				"PROMPART_TEST_CRASH_SOURCE="+src, "PROMPART_TEST_CRASH_MODE="+mode)
			output, err := cmd.CombinedOutput()
			var crashed *exec.ExitError
			if !errors.As(err, &crashed) || crashed.ExitCode() != 86 {
				t.Fatalf("crash worker = %v, output %s", err, output)
			}
			if _, err := SelectInventory(t.Context(), dir, testTenant, -10, 10); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("partial inventory readable: %v", err)
			}
			staging, err := filepath.Glob(filepath.Join(dir, stagingPrefix+"*"))
			if err != nil || (len(staging) == 1) != (mode == "mid") {
				t.Fatalf("crash stages = %v, error %v", staging, err)
			}
			first := filepath.Join(dir, (inventorySpan{0, 1}).name(), descriptorName)
			before, err := os.Stat(first)
			if err != nil {
				t.Fatal(err)
			}
			got, err := ImportBatch(t.Context(), BatchImportOptions{
				Source: src, Root: root, Tenant: testTenant, BatchSeries: 1, PartBytes: DefaultPartBytes,
			})
			if err != nil || got.ReusedParts != 1 || got.Parts != 3 || got.ManifestSHA256 != clean.ManifestSHA256 {
				t.Fatalf("resume report %+v, error %v, clean %+v", got, err, clean)
			}
			after, err := os.Stat(first)
			if err != nil || !os.SameFile(before, after) {
				t.Fatalf("sealed checkpoint was replaced: %v", err)
			}
			gotBytes := mustRead(t, filepath.Join(dir, manifestName))
			if !bytes.Equal(gotBytes, mustRead(t, filepath.Join(clean.Inventory, manifestName))) {
				t.Fatal("resumed and uninterrupted manifests differ")
			}
			if len(staging) == 1 {
				if _, err := os.Lstat(staging[0]); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("partial stage survived resume: %v", err)
				}
			}
		})
	}
}

func TestImportBatchPreservesLegacyCheckpoint(t *testing.T) {
	options := BatchImportOptions{
		Source: importFixture(t), Root: t.TempDir(), Tenant: testTenant,
		BatchSeries: 1, PartBytes: DefaultPartBytes, SourceDataFormat: SourceDataLegacy,
	}
	first, err := ImportBatch(t.Context(), options)
	if err != nil {
		t.Fatal(err)
	}
	// Model an interruption after sealing the parts and before publishing the inventory.
	if err := os.Remove(filepath.Join(first.Inventory, manifestName)); err != nil {
		t.Fatal(err)
	}
	options.SourceDataFormat = SourceDataCompact
	if _, err := ImportBatch(t.Context(), options); err == nil || !strings.Contains(err.Error(), "different source or layout") {
		t.Fatalf("explicit compact format against legacy checkpoint: %v", err)
	}
	options.SourceDataFormat = SourceDataDefault
	resumed, err := ImportBatch(t.Context(), options)
	if err != nil || resumed.ReusedParts != first.Parts || resumed.ManifestSHA256 != first.ManifestSHA256 {
		t.Fatalf("resumed = %+v, %v; initial = %+v", resumed, err, first)
	}
}

func crashImport(t *testing.T, root string) {
	t.Helper()
	runtime.GOMAXPROCS(1)
	src := os.Getenv("PROMPART_TEST_CRASH_SOURCE")
	mode := os.Getenv("PROMPART_TEST_CRASH_MODE")
	dir := filepath.Join(ImportedRoot(root), filepath.Base(src))
	first := filepath.Join(dir, (inventorySpan{0, 1}).name(), descriptorName)
	sync := filesync.Sync
	filesync.Sync = func(path string, f interface{ Sync() error }) error {
		if err := sync(path, f); err != nil {
			return err
		}
		path = filepath.Clean(path)
		between := mode == "between" && path == dir
		mid := mode == "mid" && filepath.Base(path) == dataName &&
			strings.HasPrefix(filepath.Base(filepath.Dir(path)), stagingPrefix)
		if between || mid {
			if _, err := os.Stat(first); err == nil {
				os.Exit(86)
			}
		}
		return nil
	}
	_, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: src, Root: root, Tenant: testTenant, BatchSeries: 1, PartBytes: DefaultPartBytes,
		PrepareIndexImages: os.Getenv("PROMPART_TEST_CRASH_IMAGES") == "1",
	})
	t.Fatalf("import did not reach crash point: %v", err)
}

func TestSelectRejectsInvalidInventory(t *testing.T) {
	got := runBatchFixture(t, importFixture(t), 1, DefaultPartBytes)
	path := filepath.Join(got.Inventory, manifestName)
	raw := mustRead(t, path)
	m := readBatchFixture(t, got.Inventory)
	change := func(f func(*importedInventory)) []byte {
		t.Helper()
		var changed importedInventory
		if err := json.Unmarshal(raw, &changed); err != nil {
			t.Fatal(err)
		}
		f(&changed)
		b, err := json.Marshal(changed)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	assertOpenFails := func(t *testing.T) {
		t.Helper()
		if reader, err := OpenReader(t.Context(), got.Inventory); err == nil || reader != nil {
			if reader != nil {
				defer reader.Close()
			}
			t.Fatalf("invalid inventory yielded a reader: %v", err)
		}
	}
	t.Run("missing manifest", func(t *testing.T) {
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		assertOpenFails(t)
	})
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"truncated JSON", raw[:len(raw)-1]},
		{"missing suffix", change(func(m *importedInventory) { m.Parts = m.Parts[:2] })},
		{"extra directory", change(func(m *importedInventory) { m.Parts, m.SourceSeries = m.Parts[:2], 2 })},
		{"duplicate range", change(func(m *importedInventory) { m.Parts[1] = m.Parts[0] })},
		{"wrong seal", change(func(m *importedInventory) { m.Parts[1].Descriptor = strings.Repeat("a", 64) })},
		{"wrong bound", change(func(m *importedInventory) { m.SourceBounds.MaxTime++ })},
		{"wrong counts", change(func(m *importedInventory) { m.Parts[0].Samples++ })},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, tc.data, 0600); err != nil {
				t.Fatal(err)
			}
			assertOpenFails(t)
			// A nonmatching selector must still check every part.
			rows, err := SelectInventory(t.Context(), got.Inventory, testTenant, 0, 2,
				labels.MustNewMatcher(labels.MatchEqual, prom.NameLabel, "missing"))
			if err == nil || rows != nil {
				t.Fatalf("invalid inventory yielded rows %v, error %v", rows, err)
			}
		})
	}
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	dataPath := filepath.Join(got.Inventory, m.Parts[2].name(), dataName)
	data := mustRead(t, dataPath)
	data[len(data)-1] ^= 1
	if err := os.WriteFile(dataPath, data, 0600); err != nil {
		t.Fatal(err)
	}
	assertOpenFails(t)
	if rows, err := SelectInventory(t.Context(), got.Inventory, testTenant, -10, -9); err == nil || rows != nil {
		t.Fatalf("corrupted out-of-window part yielded rows %v, error %v", rows, err)
	}
	if err := os.Remove(dataPath); err != nil {
		t.Fatal(err)
	}
	assertOpenFails(t)
	if rows, err := SelectInventory(t.Context(), got.Inventory, testTenant, -10, 10); err == nil || rows != nil {
		t.Fatalf("missing part data yielded rows %v, error %v", rows, err)
	}
}

func TestImportBatchRejectsWritableRoot(t *testing.T) {
	o := BatchImportOptions{Source: importFixture(t), Root: t.TempDir(), Tenant: testTenant, BatchSeries: 2, PartBytes: DefaultPartBytes}
	lock, err := v2root.Acquire(o.Root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ImportBatch(t.Context(), o); err == nil || !strings.Contains(err.Error(), "lock v2 root") {
		lock.Close()
		t.Fatalf("busy import root: %v", err)
	}
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(o.Root, "restart.json"), []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := ImportBatch(t.Context(), o); err == nil || !strings.Contains(err.Error(), "writable v2 store") {
		t.Fatalf("active store = %v", err)
	}
	if _, err := os.Stat(ImportedRoot(o.Root)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("refused imports created an inventory: %v", err)
	}
}

func runBatchFixture(t *testing.T, src string, batch int, capBytes uint64) BatchImportReport {
	t.Helper()
	got, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: src, Root: t.TempDir(), Tenant: testTenant, BatchSeries: batch, PartBytes: capBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func readBatchFixture(t *testing.T, dir string) importedInventory {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	got, err := readInventory(root)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestImportBatchCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	root := filepath.Join(t.TempDir(), "unused")
	_, err := ImportBatch(ctx, BatchImportOptions{
		Source: importFixture(t), Root: root, Tenant: testTenant, BatchSeries: 1, PartBytes: DefaultPartBytes,
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled import = %v", err)
	}
	if _, err := os.Stat(root); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("canceled import created root: %v", err)
	}
}
