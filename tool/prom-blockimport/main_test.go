package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
)

func TestRunVerify(t *testing.T) {
	id := ulid.ULID{15: 1}
	dir := filepath.Join(t.TempDir(), id.String())
	if err := os.MkdirAll(filepath.Join(dir, "chunks"), 0700); err != nil {
		t.Fatal(err)
	}
	meta, err := json.Marshal(map[string]any{"ulid": id, "version": 1, "minTime": 10, "maxTime": 11})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "meta.json"), meta, 0600); err != nil {
		t.Fatal(err)
	}
	w, err := index.NewWriter(t.Context(), filepath.Join(dir, "index"))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	var out, stderr bytes.Buffer
	if code := run(t.Context(), []string{"verify", "-tenant", "example", dir}, &out, &stderr); code != 0 || stderr.Len() != 0 {
		t.Fatalf("code = %d, stderr = %q", code, &stderr)
	}
	var report prompart.SourceReport
	if err := json.Unmarshal(out.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	want := prompart.SourceReport{Tenant: "example", Block: id, MinTime: 10, MaxTime: 11}
	if report != want {
		t.Fatalf("report = %+v, want %+v", report, want)
	}

	// Use the same empty, well-formed TSDB fixture for the import entry point.
	out.Reset()
	stderr.Reset()
	dest := filepath.Join(filepath.Dir(dir), "sealed")
	if code := run(t.Context(), []string{"import", "-tenant", "example", "-dest", dest, dir}, &out, &stderr); code != 0 || stderr.Len() != 0 {
		t.Fatalf("import code = %d, stderr = %q", code, &stderr)
	}
	var imported prompart.ImportReport
	if err := json.Unmarshal(out.Bytes(), &imported); err != nil {
		t.Fatal(err)
	}
	if imported.Block != id || imported.Tenant != "example" || imported.Part == "" ||
		imported.Descriptor == "" || imported.PartBytes == 0 || imported.Series != 0 || imported.Samples != 0 {
		t.Fatalf("unexpected empty block import report: %+v", imported)
	}
	if _, err := os.Stat(filepath.Join(dest, "descriptor.json")); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	stderr.Reset()
	selectArgs := []string{"select", "-tenant", "example", "-start", "10", "-end", "10", dest, imported.Descriptor}
	if code := run(t.Context(), selectArgs, &out, &stderr); code != 0 || stderr.Len() != 0 || out.String() != "[]\n" {
		t.Fatalf("select code = %d, stdout = %q, stderr = %q", code, &out, &stderr)
	}
	out.Reset()
	selectArgs[len(selectArgs)-1] = strings.Repeat("0", 64)
	if code := run(t.Context(), selectArgs, &out, &stderr); code != 1 || out.Len() != 0 ||
		!strings.Contains(stderr.String(), "descriptor digest mismatch") {
		t.Fatalf("select with wrong seal: code = %d, stdout = %q, stderr = %q", code, &out, &stderr)
	}

	out.Reset()
	stderr.Reset()
	root := filepath.Join(filepath.Dir(dir), "import")
	if code := run(t.Context(), []string{"import", "-tenant", "example", "-root", root, dir}, &out, &stderr); code != 0 || stderr.Len() != 0 {
		t.Fatalf("batch import code = %d, stderr = %q", code, &stderr)
	}
	var batch prompart.BatchImportReport
	if err := json.Unmarshal(out.Bytes(), &batch); err != nil {
		t.Fatal(err)
	}
	if batch.Block != id.String() || batch.Parts != 0 || len(batch.ManifestSHA256) != 64 {
		t.Fatalf("unexpected empty block inventory report: %+v", batch)
	}
	out.Reset()
	selectArgs = []string{"select", "-tenant", "example", "-start", "10", "-end", "10", "-inventory", batch.Inventory}
	if code := run(t.Context(), selectArgs, &out, &stderr); code != 0 || stderr.Len() != 0 || out.String() != "[]\n" {
		t.Fatalf("inventory select code = %d, stdout = %q, stderr = %q", code, &out, &stderr)
	}
	out.Reset()
	images := filepath.Join(filepath.Dir(dir), "images")
	if err := os.Mkdir(images, 0700); err != nil {
		t.Fatal(err)
	}
	prepareArgs := []string{"prepare-indexes", "-inventory", batch.Inventory, "-output", images}
	if code := run(t.Context(), prepareArgs, &out, &stderr); code != 0 || stderr.Len() != 0 || out.String() != "Prepared 0 index images\n" {
		t.Fatalf("prepare-indexes code = %d, stdout = %q, stderr = %q", code, &out, &stderr)
	}
	out.Reset()
	verifyIndexes := []string{"verify-indexes", "-inventory", batch.Inventory, "-image-dir", images, "-receipt-dir", t.TempDir()}
	if code := run(t.Context(), verifyIndexes, &out, &stderr); code != 0 || stderr.Len() != 0 || out.String() != "{\"parts\":0,\"receiptHits\":0}\n" {
		t.Fatalf("verify-indexes code = %d, stdout = %q, stderr = %q", code, &out, &stderr)
	}

}

func TestRunVerifyErrors(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct {
		name string
		args []string
		code int
		want string
	}{
		{"explicit mode required", []string{"-tenant", "example", dir}, 2, "Usage:"},
		{"tenant required", []string{"verify", dir}, 2, "Usage:"},
		{"import destination required", []string{"import", "-tenant", "example", dir}, 2, "Usage:"},
		{"ambiguous import destination", []string{"import", "-tenant", "example", "-dest", "part", "-root", "store", dir}, 2, "Usage:"},
		{"batch cap needs a root", []string{"import", "-tenant", "example", "-dest", "part", "-batch-series", "1", dir}, 2, "Usage:"},
		{"zero batch cap", []string{"import", "-tenant", "example", "-root", "store", "-part-bytes", "0", dir}, 2, "Usage:"},
		{"images require batch import", []string{"import", "-tenant", "example", "-dest", "part", "-prepare-index-images", dir}, 2, "Usage:"},
		{"sparse requires batch import", []string{"import", "-tenant", "example", "-dest", "part", "-build-sparse-index", dir}, 2, "Usage:"},
		{"sparse inventory required", []string{"prepare-sparse-indexes"}, 2, "-inventory"},
		{"verify receipt output required", []string{"verify-indexes", "-inventory", dir}, 2, "-receipt-dir"},
		{"relative receipt output", []string{"verify-indexes", "-inventory", dir, "-receipt-dir", "receipts"}, 2, "must be absolute"},
		{"image output required", []string{"prepare-indexes", "-inventory", dir}, 2, "-output"},
		{"ambiguous select input", []string{"select", "-tenant", "example", "-start", "1", "-end", "1", "-inventory", "store", "part", "digest"}, 2, "Usage:"},
		{"import tenant required", []string{"import", "-dest", "part", dir}, 2, "Usage:"},
		{"import validation error", []string{"import", "-tenant", "example", "-dest", "part", dir}, 1, "read meta.json"},
		{"single block", []string{"verify", "-tenant", "example", dir, dir}, 2, "Usage:"},
		{"empty directory argument", []string{"verify", "-tenant", "example", ""}, 2, "Usage:"},
		{"validation error", []string{"verify", "-tenant", "example", dir}, 1, "read meta.json"},
		{"whitespace tenant", []string{"verify", "-tenant", " ", dir}, 1, "tenant must be nonempty UTF-8"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, stderr bytes.Buffer
			code := run(t.Context(), tc.args, &out, &stderr)
			if code != tc.code || out.Len() != 0 || !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("code = %d, stdout = %q, stderr = %q", code, &out, &stderr)
			}
		})
	}
}

func writeImportTestBlock(t *testing.T) string {
	t.Helper()
	id := ulid.ULID{15: 1}
	dir := filepath.Join(t.TempDir(), id.String())
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	meta, err := json.Marshal(map[string]any{"ulid": id, "version": 1, "minTime": 10, "maxTime": 11})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "meta.json"), meta, 0600); err != nil {
		t.Fatal(err)
	}
	writer, err := chunks.NewWriter(filepath.Join(dir, "chunks"), chunks.WithSegmentSize(4096))
	if err != nil {
		t.Fatal(err)
	}
	chunk := chunkenc.NewXORChunk()
	appender, err := chunk.Appender()
	if err != nil {
		t.Fatal(err)
	}
	appender.Append(0, 10, 1)
	chunkMetas := []chunks.Meta{{Chunk: chunk, MinTime: 10, MaxTime: 10}}
	if err := writer.WriteChunks(chunkMetas...); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	idx, err := index.NewWriter(t.Context(), filepath.Join(dir, "index"))
	if err != nil {
		t.Fatal(err)
	}
	for _, sym := range []string{"__name__", "example_total"} {
		if err := idx.AddSymbol(sym); err != nil {
			t.Fatal(err)
		}
	}
	if err := idx.AddSeries(0, labels.FromStrings("__name__", "example_total"), chunkMetas...); err != nil {
		t.Fatal(err)
	}
	if err := idx.Close(); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestRunImportSourceFormats(t *testing.T) {
	dir := writeImportTestBlock(t)
	var want []byte
	for _, layout := range []struct {
		version, flag string
	}{
		{version: "prom-part-local-source-v2"},
		{version: "prom-part-local-source-v1", flag: "-compact-source-data=false"},
	} {
		for _, mode := range []string{"-root", "-dest"} {
			t.Run(layout.version+"/"+mode[1:], func(t *testing.T) {
				dest := t.TempDir()
				if mode == "-dest" {
					dest = filepath.Join(dest, "part")
				}
				args := []string{"import", "-tenant", "example", mode, dest}
				if layout.flag != "" {
					args = append(args, layout.flag)
				}
				var out, stderr bytes.Buffer
				if code := run(t.Context(), append(args, dir), &out, &stderr); code != 0 || stderr.Len() != 0 {
					t.Fatalf("import exit %d: %s", code, &stderr)
				}
				query := []string{"select", "-tenant", "example", "-start", "10", "-end", "10"}
				part := dest
				if mode == "-root" {
					var report prompart.BatchImportReport
					if err := json.Unmarshal(out.Bytes(), &report); err != nil || report.Parts != 1 {
						t.Fatalf("batch import = %+v, %v", report, err)
					}
					parts, err := filepath.Glob(filepath.Join(report.Inventory, "part-*"))
					if err != nil || len(parts) != 1 {
						t.Fatalf("parts = %v, %v", parts, err)
					}
					part = parts[0]
					query = append(query, "-inventory", report.Inventory)
					out.Reset()
					retryArgs := []string{"import", "-tenant", "example", "-root", dest, dir}
					if code := run(t.Context(), retryArgs, &out, &stderr); code != 0 || stderr.Len() != 0 {
						t.Fatalf("retry without format exit %d: %s", code, &stderr)
					}
					var retry prompart.BatchImportReport
					if err := json.Unmarshal(out.Bytes(), &retry); err != nil || retry.ReusedParts != 1 ||
						retry.ManifestSHA256 != report.ManifestSHA256 {
						t.Fatalf("batch retry = %+v, %v", retry, err)
					}
				} else {
					var report prompart.ImportReport
					if err := json.Unmarshal(out.Bytes(), &report); err != nil || report.Samples != 1 {
						t.Fatalf("single import = %+v, %v", report, err)
					}
					query = append(query, dest, report.Descriptor)
				}
				raw, err := os.ReadFile(filepath.Join(part, "descriptor.json"))
				if err != nil {
					t.Fatal(err)
				}
				var descriptor struct{ Version string }
				if err := json.Unmarshal(raw, &descriptor); err != nil || descriptor.Version != layout.version {
					t.Fatalf("descriptor version = %q, %v; want %q", descriptor.Version, err, layout.version)
				}
				out.Reset()
				if code := run(t.Context(), query, &out, &stderr); code != 0 || stderr.Len() != 0 ||
					!bytes.Contains(out.Bytes(), []byte("example_total")) {
					t.Fatalf("select exit %d: %s (%s)", code, &stderr, &out)
				}
				if want == nil {
					want = bytes.Clone(out.Bytes())
				} else if !bytes.Equal(out.Bytes(), want) {
					t.Fatalf("select = %s; want %s", &out, want)
				}
			})
		}
	}
}

func TestRunImportIndexOptions(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("mmap serving is unavailable")
	}
	dir := writeImportTestBlock(t)
	for _, tc := range []struct {
		name       string
		flags      []string
		wantImage  int
		wantSparse int
	}{
		{name: "default"},
		{name: "prepare", flags: []string{"-prepare-index-images"}, wantImage: 1},
		{name: "both", flags: []string{"-prepare-index-images", "-build-sparse-index"}, wantImage: 1, wantSparse: 1},
		{name: "compact", flags: []string{"-prepare-index-images", "-build-sparse-index", "-compact-source-data"}, wantImage: 1, wantSparse: 1},
		{name: "skip image only", flags: []string{"-skip-index-images", "-prepare-index-images", "-build-sparse-index"}, wantSparse: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			args := []string{"import", "-tenant", "example", "-root", root}
			args = append(append(args, tc.flags...), dir)
			var out, stderr bytes.Buffer
			if code := run(t.Context(), args, &out, &stderr); code != 0 {
				t.Fatalf("import exit %d: %s", code, &stderr)
			}
			var report prompart.BatchImportReport
			if err := json.Unmarshal(out.Bytes(), &report); err != nil || report.Parts != 1 {
				t.Fatalf("import = %+v, %v", report, err)
			}
			files, err := filepath.Glob(filepath.Join(report.Inventory, "part-*", "*.mmap"))
			if err != nil || len(files) != tc.wantImage {
				t.Fatalf("mmap files = %v, %v; want %d", files, err, tc.wantImage)
			}
			pattern := filepath.Join(report.Inventory, "part-*", "index.sparse.verified")
			files, err = filepath.Glob(pattern)
			if err != nil || len(files) != tc.wantSparse {
				t.Fatalf("sparse receipts = %v, %v; want %d", files, err, tc.wantSparse)
			}
			if tc.name == "compact" {
				out.Reset()
				if code := run(t.Context(), args, &out, &stderr); code != 0 {
					t.Fatalf("compact retry exit %d: %s", code, &stderr)
				}
				var retry prompart.BatchImportReport
				if err := json.Unmarshal(out.Bytes(), &retry); err != nil || retry.ReusedParts != 1 || retry.ManifestSHA256 != report.ManifestSHA256 {
					t.Fatalf("compact retry = %+v, %v", retry, err)
				}
				out.Reset()
				if code := run(t.Context(), []string{"import", "-tenant", "example", "-root", root, "-compact-source-data=false", dir}, &out, &stderr); code != 1 || !strings.Contains(stderr.String(), "different source or layout") {
					t.Fatalf("retry with different format: exit %d, %s", code, &stderr)
				}
			}
			if tc.name == "default" {
				out.Reset()
				args := []string{"prepare-sparse-indexes", "-inventory", report.Inventory}
				if code := run(t.Context(), args, &out, &stderr); code != 0 || out.String() != "Prepared 1 sparse indexes\n" {
					t.Fatalf("offline prepare exit %d: %s (%s)", code, &stderr, &out)
				}
				files, err = filepath.Glob(pattern)
				if err != nil || len(files) != 1 {
					t.Fatalf("offline sparse receipt = %v, %v", files, err)
				}
			}
		})
	}
}
