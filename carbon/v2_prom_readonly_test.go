package carbon

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/oklog/ulid/v2"
)

func TestClassicConfigWithoutPromReadOnly(t *testing.T) {
	// Match the existing no-[v2] default output and exercise explicit opt-out.
	var rendered bytes.Buffer
	if err := toml.NewEncoder(&rendered).Encode(NewConfig()); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(rendered.String(), "[v2]") {
		t.Fatal("classic default exposes an enabled-mode section")
	}
	path := filepath.Join(t.TempDir(), "carbon.conf")
	cfg, err := ReadConfig("")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("[v2]\nenabled = false\nprom-read-only = false\n"), 0600); err != nil {
		t.Fatal(err)
	}
	optOut, err := ReadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if optOut.PrometheusReadOnly() || len(optOut.unknownKeys) != 0 {
		t.Fatalf("explicit opt-out selected v2 or had unknown keys (%v)", optOut.unknownKeys)
	}
	optOut.V2 = nil
	var classic, explicit bytes.Buffer
	if err := toml.NewEncoder(&classic).Encode(cfg); err != nil {
		t.Fatal(err)
	}
	if err := toml.NewEncoder(&explicit).Encode(optOut); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(classic.Bytes(), explicit.Bytes()) {
		t.Fatal("explicit opt-out changed classic settings")
	}
}

func TestPromReadOnlyWriterSettings(t *testing.T) {
	root := t.TempDir()
	newReadConfig := func() *Config {
		cfg := NewConfig()
		cfg.V2 = &v2Config{Enabled: true, PromReadOnly: true, PromPartsPath: root}
		cfg.Carbonserver.Enabled = true
		cfg.Whisper.Enabled = false
		cfg.Tcp.Enabled, cfg.Udp.Enabled, cfg.Pickle.Enabled = false, false, false
		cfg.Grpc.Enabled, cfg.Carbonlink.Enabled = false, false
		return cfg
	}

	if err := validateV2Config(newReadConfig()); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		edit func(*Config)
	}{
		{"enabled required", func(c *Config) { c.V2.Enabled = false }},
		{"read-only required", func(c *Config) { c.V2.PromReadOnly = false }},
		{"read budgets require read-only", func(c *Config) {
			c.V2 = &v2Config{PromRowReadBytes: 8192}
		}},
		{"select memory budget requires Prometheus", func(c *Config) {
			c.V2 = &v2Config{PromSelectMemoryBytes: 8192}
		}},
		{"sparse requires read-only", func(c *Config) {
			c.V2 = &v2Config{PromSparseIndexMinAge: &Duration{time.Hour}}
		}},
		{"path required", func(c *Config) { c.V2.PromPartsPath = "" }},
		{"absolute path required", func(c *Config) { c.V2.PromPartsPath = "parts" }},
		{"http required", func(c *Config) { c.Carbonserver.Enabled = false }},
		{"persister", func(c *Config) { c.Whisper.Enabled = true }},
		{"pebble", func(c *Config) { c.Whisper.StorageBackend = "pebble-chunk" }},
		{"handoff supervisor", func(c *Config) { c.Dump.HandoffSupervisor = true }},
		{"input handoff", func(c *Config) { c.Dump.StoreInputHandoff = true }},
		{"tcp", func(c *Config) { c.Tcp.Enabled = true }},
		{"udp", func(c *Config) { c.Udp.Enabled = true }},
		{"pickle", func(c *Config) { c.Pickle.Enabled = true }},
		{"grpc", func(c *Config) { c.Grpc.Enabled = true }},
		{"carbonserver grpc", func(c *Config) { c.Carbonserver.Grpc.Enabled = true }},
		{"carbonlink", func(c *Config) { c.Carbonlink.Enabled = true }},
		{"receiver", func(c *Config) { c.Receiver = map[string]map[string]interface{}{"tcp": nil} }},
		{"tags", func(c *Config) { c.Tags.Enabled = true }},
		{"buckyd", func(c *Config) { c.Buckyd.Enabled = true }},
		{"dump", func(c *Config) { c.Dump.Enabled = true }},
		{"input log", func(c *Config) { c.InputLog.Enabled = true }},
		{"v2 writer mode", func(c *Config) { c.unknownKeys = []toml.Key{{"v2", "mode"}} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := newReadConfig()
			tc.edit(cfg)
			if err := validateV2Config(cfg); err == nil {
				t.Fatal("incompatible config passed validation")
			}
		})
	}
	app := New("")
	app.Config = newReadConfig()
	if err := app.startV2PromReadOnly(); err == nil || app.Carbonserver != nil {
		t.Fatalf("missing inventory reached listener startup: %v", err)
	}
}

func TestPromQueryConfig(t *testing.T) {
	const settings = `
[whisper]
enabled = false
[tcp]
enabled = false
[udp]
enabled = false
[pickle]
enabled = false
[grpc]
enabled = false
[carbonlink]
enabled = false
[carbonserver]
enabled = true
[v2]
enabled = true
prom-read-only = true
`
	root := t.TempDir()
	path := filepath.Join(root, "carbon.conf")
	for _, tc := range []struct {
		name, extra, wantErr      string
		imageDir, receiptDir      string
		useImported               bool
		auxiliary                 bool
		postings, blocks          int64
		sparseAge                 time.Duration
		workers, rowBytes, shards int
		residentBytes             int64
		selectMemoryBytes         int64
	}{
		{name: "absent"},
		{name: "both cache budgets", extra: "prom-postings-cache-bytes = 1024\nprom-blocks-cache-bytes = 2048\n", postings: 1024, blocks: 2048},
		{name: "read budgets", extra: "prom-select-workers = 4\nprom-row-read-bytes = 8192\nprom-label-resident-bytes = 32768\n", workers: 4, rowBytes: 8192, residentBytes: 32768},
		{name: "explicit single cache", extra: "prom-cache-shards = 1\n", shards: 1},
		{name: "sharded caches", extra: "prom-cache-shards = 16\n", shards: 16},
		{name: "negative shard count", extra: "prom-cache-shards = -1\n", wantErr: "v2.prom-cache-shards must be between 0 and 16"},
		{name: "too many shards", extra: "prom-cache-shards = 17\n", wantErr: "v2.prom-cache-shards must be between 0 and 16"},
		{name: "negative workers", extra: "prom-select-workers = -1\n", wantErr: "read and worker budgets"},
		{name: "negative read budget", extra: "prom-row-read-bytes = -1\n", wantErr: "read and worker budgets"},
		{name: "negative resident budget", extra: "prom-label-resident-bytes = -1\n", wantErr: "read and worker budgets"},
		{name: "shared select budget", extra: "prom-select-memory-budget-bytes = 1048576\n", selectMemoryBytes: 1048576},
		{name: "negative select budget", extra: "prom-select-memory-budget-bytes = -1\n", wantErr: "prom-select-memory-budget-bytes must be non-negative"},
		{name: "explicit zero budget", extra: "prom-postings-cache-bytes = 0\n"},
		{name: "mmap directory", extra: "prom-mmap-index-dir = '" + root + "'\n", imageDir: root},
		{name: "sparse age", extra: "prom-sparse-index-min-age = '72h'\n", sparseAge: 72 * time.Hour},
		{name: "negative sparse age", extra: "prom-sparse-index-min-age = '-1h'\n", wantErr: "minimum age must be non-negative"},
		{name: "invalid sparse age", extra: "prom-sparse-index-min-age = 'seven days'\n", wantErr: "invalid duration"},
		{name: "relative mmap directory", extra: "prom-mmap-index-dir = 'images'\n", wantErr: "mmap index directory must be absolute"},
		{name: "imported and external receipts", extra: "prom-use-imported-indexes = true\nprom-index-receipt-dir = '" + root + "'\n", useImported: true, receiptDir: root},
		{name: "relative receipt directory", extra: "prom-use-imported-indexes = true\nprom-index-receipt-dir = 'receipts'\n", wantErr: "index receipt directory must be absolute"},
		{name: "receipt directory without images", extra: "prom-index-receipt-dir = '" + root + "'\n", wantErr: "index receipt directory requires mmap images"},
		{name: "negative budget", extra: "prom-blocks-cache-bytes = -1\n", wantErr: "cache budgets must be non-negative"},
		{name: "present", extra: "[v2.prom-query]\nmax_fetched_series_per_query = 3\nmax_fetched_chunks_per_query = 4\nmax_samples_per_query = 5\n"},
		{name: "auxiliary opt-in", extra: "[v2.prom-query]\nauxiliary-enabled = true\nmax_fetched_series_per_query = 3\nmax_fetched_chunks_per_query = 4\nmax_samples_per_query = 5\n", auxiliary: true},
		{name: "negative", extra: "[v2.prom-query]\nmax_fetched_chunks_per_query = -1\n", wantErr: "max_fetched_chunks_per_query must be non-negative"},
		{name: "unknown", extra: "[v2.prom-query]\nmax_samples = 3\n", wantErr: "unsupported v2.prom-read-only setting"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(settings+"prom-parts-path = '"+root+"'\n"+tc.extra), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := ReadConfig(path)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("read config = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.V2.PromSelectMemoryBytes != tc.selectMemoryBytes {
				t.Fatalf("Select memory budget = %d, want %d", cfg.V2.PromSelectMemoryBytes, tc.selectMemoryBytes)
			}
			options := cfg.V2.promReaderOptions()
			if options.PostingsCacheBytes != tc.postings || options.BlocksCacheBytes != tc.blocks ||
				options.MmapIndexDir != tc.imageDir || options.UseImportedIndexes != tc.useImported ||
				options.IndexReceiptDir != tc.receiptDir || options.SparseIndexMinAge != tc.sparseAge ||
				options.CacheShards != tc.shards || options.SelectWorkers != tc.workers || options.RowReadBytes != tc.rowBytes || options.LabelResidentBytes != tc.residentBytes {
				t.Fatalf("unexpected reader options: %+v", options)
			}
			q := cfg.V2.PromQuery
			if !strings.HasPrefix(tc.extra, "[v2.prom-query]") {
				if q != nil {
					t.Fatalf("unconfigured query limits = %+v", q)
				}
				return
			}
			if q == nil || q.MaxFetchedSeries != 3 || q.MaxFetchedChunks != 4 || q.MaxSamples != 5 || q.AuxiliaryEnabled != tc.auxiliary {
				t.Fatalf("query limits = %+v", q)
			}
		})
	}
}

func TestPromHistoryFileBucketConfig(t *testing.T) {
	const settings = `
[whisper]
enabled = false
[tcp]
enabled = false
[udp]
enabled = false
[pickle]
enabled = false
[grpc]
enabled = false
[carbonlink]
enabled = false
[carbonserver]
enabled = true
listen = "127.0.0.1:0"
[v2]
enabled = true
prom-read-only = true
[v2.prom-history.tenants."example.team"]
`
	root := t.TempDir()
	path := filepath.Join(root, "carbon.conf")
	for _, tc := range []struct {
		name, options, wantErr string
	}{
		{name: "absolute bucket", options: "file-bucket = " + strconv.Quote(root)},
		{name: "directory absent", options: "file-bucket = " + strconv.Quote(filepath.Join(root, "missing")), wantErr: "open Prometheus history"},
		{name: "relative bucket", options: "file-bucket = \"relative\"", wantErr: "file-bucket must be absolute"},
		{name: "cutover without native inventory", options: "file-bucket = " + strconv.Quote(root) + "\ncutover-ms = 1", wantErr: "cutover-ms requires a native Prometheus inventory"},
		{name: "zero history timeout", options: "file-bucket = " + strconv.Quote(root) + "\nstartup-header-prepare-timeout = \"0s\"", wantErr: "startup-header-prepare-timeout must be positive"},
		{name: "live file bucket", options: "file-bucket = " + strconv.Quote(root) +
			"\nsync-interval = \"1m\"\ndeletion-delay = \"50m\"\nmax-index-age = \"1h\"\nscan-if-index-missing = true"},
		{name: "negative sync interval", options: "file-bucket = " + strconv.Quote(root) +
			"\nsync-interval = \"-1s\"", wantErr: "sync-interval"},
		{name: "missing bucket", wantErr: "file-bucket must be absolute"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(settings+tc.options+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
			app := New(path)
			err := app.ParseConfig()
			if err == nil {
				err = app.startV2PromReadOnly()
				if app.Carbonserver != nil {
					t.Cleanup(func() {
						if err := app.Carbonserver.Stop(); err != nil {
							t.Error(err)
						}
					})
				}
			}
			if tc.wantErr == "" {
				if err != nil || app.Carbonserver == nil || !app.Carbonserver.SelectCapabilities().NativeHistograms {
					t.Fatalf("history-only listener failed to start: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want %q", err, tc.wantErr)
			}
		})
	}
}

func TestPromHistoryS3Config(t *testing.T) {
	const settings = `
[whisper]
enabled = false
[tcp]
enabled = false
[udp]
enabled = false
[pickle]
enabled = false
[grpc]
enabled = false
[carbonlink]
enabled = false
[carbonserver]
enabled = true
listen = "127.0.0.1:0"
[v2]
enabled = true
prom-read-only = true
[v2.prom-history.tenants."example.team"]
`
	root := t.TempDir()
	name := filepath.Join(root, "carbon.conf")
	s3 := `[v2.prom-history.tenants."example.team".s3]
bucket = "example-history"
prefix = "archive/example.team"
region = "us-east-1"
path-style = true
header-cache-bytes = 131072
page-cache-bytes = 65536
disk-page-cache-bytes = 1048576
index-sections-cache-bytes = 8388608
cache-dir = ` + strconv.Quote(root) + "\n"
	for _, tc := range []struct {
		name, options, wantErr string
	}{
		{name: "explicit S3", options: s3},
		{name: "ambiguous source", options: "file-bucket = " + strconv.Quote(root) + "\n" + s3, wantErr: "mutually exclusive"},
		{name: "missing region", options: strings.Replace(s3, `region = "us-east-1"`, "", 1), wantErr: "bucket and region"},
		{name: "invalid prefix", options: strings.Replace(s3, "archive/example.team", "archive/../example.team", 1), wantErr: "invalid object key"},
		{name: "missing header budget", options: strings.Replace(s3, "header-cache-bytes = 131072", "", 1), wantErr: "header-cache-bytes"},
		{name: "invalid disk budget", options: strings.Replace(s3, "disk-page-cache-bytes = 1048576", "disk-page-cache-bytes = -1", 1), wantErr: "disk-page-cache-bytes"},
		{name: "invalid index sections budget", options: strings.Replace(s3, "index-sections-cache-bytes = 8388608", "index-sections-cache-bytes = -1", 1), wantErr: "index-sections-cache-bytes"},
		{name: "invalid timeout", options: s3 + "startup-timeout = \"0s\"\n", wantErr: "startup-timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(name, []byte(settings+tc.options), 0600); err != nil {
				t.Fatal(err)
			}
			app := New(name)
			err := app.ParseConfig()
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("config error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			mount := app.Config.V2.PromHistory.Tenants["example.team"].source().S3Bucket
			if mount == nil || mount.Prefix != "archive/example.team" || mount.CacheDir != root ||
				mount.HeaderCacheBytes != 131072 || mount.PageCacheBytes != 65536 ||
				mount.DiskPageCacheBytes != 1048576 || mount.IndexSectionsCacheBytes != 8388608 || !mount.Client.PathStyle {
				t.Fatalf("S3 mount = %+v", mount)
			}
		})
	}
}

func TestPromHistoryHeaderStartupTimeout(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "example")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "example")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	block := ulid.ULID{15: 1}.String()
	prefix := "/example-history/archive/example.team/" + block
	var requestedHeader atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/example-history":
			fmt.Fprintf(w, `<ListBucketResult><Contents><Key>archive/example.team/%s/meta.json</Key></Contents></ListBucketResult>`, block)
		case prefix + "/meta.json":
			fmt.Fprintf(w, `{"ulid":%q,"version":1,"minTime":1,"maxTime":10}`, block)
		case prefix + "/index":
			if r.Method == http.MethodHead {
				w.Header().Set("ETag", `"index-v1"`)
				w.Header().Set("Content-Length", "1000")
				return
			}
			requestedHeader.Store(true)
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
				http.Error(w, "startup cancellation did not reach the object read", http.StatusInternalServerError)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	app := New("")
	app.Config = NewConfig()
	app.Config.V2 = &v2Config{PromHistory: &promHistoryConfig{Tenants: map[string]promHistoryTenantConfig{
		"example.team": {
			StartupHeaderPrepareTimeout: &Duration{150 * time.Millisecond},
			S3: &promHistoryS3Config{
				Bucket: "example-history", Prefix: "archive/example.team", Region: "us-east-1",
				Endpoint: server.URL, PathStyle: true, CacheDir: t.TempDir(), HeaderCacheBytes: 64 << 10,
			},
		},
	}}}
	app.Config.Carbonserver.Listen = "127.0.0.1:0"
	start := time.Now()
	err := app.startV2PromReadOnly()
	if app.Carbonserver != nil {
		t.Cleanup(func() { _ = app.Carbonserver.Stop() })
		t.Error("listener started with an incomplete history snapshot")
	}
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "example.team") {
		t.Fatalf("startup = %v, want tenant history deadline", err)
	}
	if !requestedHeader.Load() {
		t.Error("startup timed out before fetching the sparse header")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("150ms startup timer returned after %v", elapsed)
	}
}
