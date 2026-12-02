package storeinspect

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func comparisonFiles(t *testing.T, texts [3]string) []string {
	t.Helper()
	args := make([]string, 3)
	for i, text := range texts {
		args[i] = filepath.Join(t.TempDir(), "sample.jsonl")
		must(t, os.WriteFile(args[i], []byte(text), 0600))
	}
	return args
}
func TestCompareValidation(t *testing.T) {
	const s = "{\"type\":\"summary\",\"sample_mod\":1000,\"sample_live\":1,\"missing_files\":0}\n"
	const n = "{\"type\":\"name\",\"name\":\"a\",\"kind\":1}\n"
	const b = "{\"type\":\"bytes\",\"name\":\"a\",\"encoded_bytes\":10,\"retentions\":[],\"oldest\":[]}\n"
	for _, tc := range []struct {
		name, mode string
		rows       [3]string
		want       string
	}{
		{"missing-summary", "compare-names", [3]string{n + s, n, n + s}, "missing summaries"},
		{"different-mod", "compare-names", [3]string{n + s, n + s, n + strings.ReplaceAll(s, "1000", "500")}, "different sample_mod"},
		{"zero-mod", "compare-names", [3]string{s, s, strings.ReplaceAll(s, "1000", "0")}, "different sample_mod"},
		{"duplicate", "compare-names", [3]string{n + n + s, n + s, n + s}, "sorted unique"},
		{"duplicate-deleted", "compare-names", [3]string{strings.ReplaceAll(n, "\"kind\":1", "\"kind\":0") + n + s, s, s}, "sorted unique"},
		{"bytes-duplicate-error", "compare-bytes", [3]string{strings.ReplaceAll(b, "\"encoded_bytes\":10", "\"error\":\"failed\"") + b, b, b}, "sorted unique"},
		{"wrong-names", "compare-names", [3]string{b, n + s, n + s}, "expected inspect names"},
		{"wrong-bytes", "compare-bytes", [3]string{n, b, b}, "expected inspect bytes"},
		{"large-line", "compare-names", [3]string{strings.Repeat(" ", 65536) + "\n", s, s}, "exceeds 64 KiB"},
		{"malformed", "compare-bytes", [3]string{"{\n", b, b}, "unexpected end"},
		{"missing-encoded", "compare-bytes", [3]string{strings.ReplaceAll(b, "\"encoded_bytes\":10,", ""), b, b}, "encoded_bytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := append([]string{tc.mode}, comparisonFiles(t, tc.rows)...)
			var out bytes.Buffer
			err := Main(args, &out)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err=%v want %s", err, tc.want)
			}
			if out.Len() != 0 {
				t.Fatal("partial result after validation failure")
			}
		})
	}
	for _, mode := range []string{"compare-names", "compare-bytes"} {
		if Main([]string{mode}, io.Discard) == nil {
			t.Fatal("missing paths accepted")
		}
	}
}
func TestDiskAccounting(t *testing.T) {
	root := t.TempDir()
	store := filepath.Join(root, "store")
	must(t, os.Mkdir(store, 0700))
	must(t, os.WriteFile(filepath.Join(store, "0001.sst"), bytes.Repeat([]byte("x"), 8192), 0600))
	must(t, os.Link(filepath.Join(store, "0001.sst"), filepath.Join(store, "0003.sst")))
	must(t, os.WriteFile(filepath.Join(store, "0002.log"), []byte("wal"), 0600))
	must(t, os.Mkdir(filepath.Join(store, "metadata-cache-v1-extra"), 0700))
	must(t, os.Symlink(store, filepath.Join(root, "alias")))
	must(t, os.Symlink("missing", filepath.Join(store, "dangling")))
	sparse, err := os.Create(filepath.Join(store, "sparse.sst"))
	must(t, err)
	must(t, sparse.Truncate(1<<20))
	must(t, sparse.Close())
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Error("non-GET metrics request")
		}
		fmt.Fprint(w, "pebble_level_bytes{level=\"0\"} 10\npebble_level_bytes{level=\"6\"} 100\n")
	}))
	defer server.Close()
	r, err := accountDisk(context.Background(), root, store, server.URL)
	must(t, err)
	if r.LSM != 110 || r.Groups["sst"].Logical != 8192+(1<<20) || r.Groups["sst"].Entries != 2 || r.Visited != 9 {
		t.Fatalf("%+v groups=%+v", r, r.Groups["sst"])
	}
	total := int64(0)
	for _, row := range r.Top {
		total += row.Allocated
	}
	if total != r.Accounted || r.Used-r.Accounted != r.Residual {
		t.Fatal("inconsistent physical accounting")
	}
	noMetrics, err := accountDisk(context.Background(), root, store, "")
	must(t, err)
	if len(noMetrics.Levels) != 0 {
		t.Fatal(noMetrics.Levels)
	}
	_, err = accountDisk(context.Background(), store, root, "")
	if err == nil {
		t.Fatal("outside store accepted")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = accountDisk(ctx, root, store, "")
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
func TestMetricsFailures(t *testing.T) {
	for _, tc := range []struct{ body, want string }{
		{"other 1\n", "no pebble_level_bytes"},
		{"pebble_level_bytes{level=\"0\"} 1\npebble_level_bytes{level=\"0\",db=\"other\"} 2\n", "multiple metric series"},
		{strings.Repeat("x", metricsBudget+1), "exceeds 16 MiB"},
		{"pebble_level_bytes{level=\"0\"} invalid\n", "invalid syntax"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, tc.body) }))
			defer server.Close()
			r := diskReport{Levels: map[string]float64{}}
			err := r.readMetrics(context.Background(), server.URL)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("%v", err)
			}
		})
	}
}

// Set STOREINSPECT_PYTHON_REFERENCE to an external reference implementation to
// check every table byte-for-byte, including density medians and rounding.
func TestTableReference(t *testing.T) {
	tables := []any{
		summary{Type: "summary", Mode: "ids", Bins: []bin{{From: 0, CatalogSets: 1, U: 1000}, {From: 10, CatalogSets: 1, T: 2000}, {From: 20, CatalogSets: 1, U: 100000}, {From: 30, U: 1000}}},
		summary{Type: "summary", Mode: "ids", Bins: []bin{{From: 0}, {From: 10, CatalogSets: 2}}},
		diskReport{Type: "disk", LSM: 1 << 30, Groups: map[string]*diskGroup{"sst": {Logical: 1 << 30, Allocated: 2 << 30}}, Top: map[string]*diskGroup{"a": {Allocated: 20}, "b": {Allocated: 20}}, topOrder: []string{"b", "a"}, Used: 3 << 30, Residual: 1 << 30},
		replicasReport{Type: "replicas", Mod: 1000, Membership: map[string]int64{"123": 10, "1": 2}},
		pairedReport{Type: "paired_bytes", Pairs: map[string]*pair{"12": {Names: 1, LeftBytes: 123456, RightBytes: 345678, LeftOlder: 1}}},
	}
	for i, data := range tables {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			var out bytes.Buffer
			must(t, writeTable(&out, data))
			if out.Len() == 0 {
				t.Fatal("empty table")
			}
			// JSON dictionaries preserve order. Use the same order when reconstructing
			// the reference table from JSON rather than the live traversal.
			if d, ok := data.(diskReport); ok {
				d.topOrder = sortedKeys(d.Top)
				data = d
				out.Reset()
				must(t, writeTable(&out, data))
			}
			if reference := os.Getenv("STOREINSPECT_PYTHON_REFERENCE"); reference != "" {
				raw, err := json.Marshal(data)
				must(t, err)
				cmd := exec.Command("python3", "-B", "-c", `import importlib.util,json,sys; s=importlib.util.spec_from_file_location('reference',sys.argv[1]); m=importlib.util.module_from_spec(s);s.loader.exec_module(m);m.table(json.load(sys.stdin))`, reference)
				cmd.Stdin = bytes.NewReader(raw)
				expected, err := cmd.CombinedOutput()
				must(t, err)
				if out.String() != string(expected) {
					t.Fatalf("got %s want %s", out.String(), expected)
				}
			}
			if err := writeTable(failingWriter{}, data); err == nil {
				t.Fatal("output failure swallowed")
			}
		})
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, io.ErrClosedPipe }
