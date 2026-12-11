package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/oklog/ulid/v2"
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
