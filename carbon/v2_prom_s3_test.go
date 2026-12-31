package carbon

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPromReadOnlyS3Config(t *testing.T) {
	const settings = `[whisper]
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
	base := `
[v2.prom-parts-s3]
bucket = "example-metrics"
region = "us-east-1"
endpoint = "https://objects.example.net"
path-style = true
concurrent-gets = 4
startup-timeout = "4m"
request-timeout = "20s"
[v2.prom-parts-s3.manifests]
sample = "` + strings.Repeat("12", 32) + `"
`
	const sealCache = "\ncache-path = '/var/cache/go-carbon'\ncache-bytes = 1048576\ncache-intake-seals-only = true"
	path := filepath.Join(t.TempDir(), "carbon.conf")
	for _, tc := range []struct{ name, v2, s3, wantErr string }{
		{"valid", settings, base, ""},
		{"requires sealed mode", strings.Replace(settings, "prom-read-only = true", "prom-read-only = false", 1), base, "both enabled and prom-read-only"},
		{"requires enabled", strings.Replace(settings, "[v2]\nenabled = true", "[v2]\nenabled = false", 1), base, "both enabled and prom-read-only"},
		{"conflicts with local path", settings + `prom-parts-path = "/var/lib/go-carbon/store"` + "\n", base, "mutually exclusive"},
		{"local indexes unsupported", settings + "prom-use-imported-indexes = true\n", base, "local index options"},
		{"invalid endpoint", settings, strings.Replace(base, "https://objects.example.net", "file:///store", 1), "HTTP(S) URL"},
		{"invalid concurrency", settings, strings.Replace(base, "concurrent-gets = 4", "concurrent-gets = 33", 1), "between 0 and 32"},
		{"parallel ranges", settings, strings.Replace(base, "path-style = true", "path-style = true\nquery-read-workers = 4", 1), ""},
		{"invalid query workers", settings, strings.Replace(base, "path-style = true", "path-style = true\nquery-read-workers = 33", 1), "query-read-workers must be"},
		{"invalid timeout", settings, strings.Replace(base, `"20s"`, `"-1s"`, 1), "non-negative"},
		{"disk cache enabled", settings, strings.Replace(base, "path-style = true", "path-style = true\ncache-path = '/var/cache/go-carbon'\ncache-bytes = 1048576", 1), ""},
		{"intake-seal-only cache", settings, strings.Replace(base, "path-style = true", "path-style = true\nblock-uploads-prefix = 'owner'"+sealCache, 1), ""},
		{"managed catalog", settings, strings.Replace(base, "path-style = true", "path-style = true\nmanaged-retention-catalog-prefix = 'compact'", 1), ""},
		{"invalid catalog prefix", settings, strings.Replace(base, "path-style = true", "path-style = true\nmanaged-retention-catalog-prefix = 'other/scope'", 1), "managed-retention-catalog-prefix"},
		{"seal cache requires discovery", settings, strings.Replace(base, "path-style = true", "path-style = true"+sealCache, 1), "requires a disk cache and block-uploads-prefix"},
		{"seal cache requires disk cache", settings, strings.Replace(base, "path-style = true", "path-style = true\nblock-uploads-prefix = 'owner'\ncache-intake-seals-only = true", 1), "requires a disk cache and block-uploads-prefix"},
		{"disk cache budget required", settings, strings.Replace(base, "path-style = true", "path-style = true\ncache-path = '/var/cache/go-carbon'", 1), "positive cache-bytes"},
		{"disk cache path required", settings, strings.Replace(base, "path-style = true", "path-style = true\ncache-bytes = 1048576", 1), "absolute cache-path"},
		{"invalid pin", settings, base + `second = "` + strings.Repeat("12", 33) + "\"\n", "invalid committed manifest pin"},
		{"unknown writer option", settings, strings.Replace(base, "path-style = true", "path-style = true\nwrite-prefix = 'draft'", 1), "unsupported v2.prom-read-only setting"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(tc.v2+tc.s3), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := ReadConfig(path)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("read config: %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			options := cfg.V2.PromPartsS3.readerConfig()
			if !cfg.PrometheusReadOnly() || options.Bucket != "example-metrics" || options.Client.Region != "us-east-1" ||
				!options.Client.PathStyle || options.ConcurrentGets != 4 || options.StartupTimeout != 4*time.Minute ||
				options.RequestTimeout != 20*time.Second || options.Manifests["sample"] != strings.Repeat("12", 32) {
				t.Fatalf("unexpected S3 config: %+v", options)
			}
			if tc.name == "disk cache enabled" && (options.CachePath != "/var/cache/go-carbon" || options.CacheBytes != 1048576) {
				t.Fatalf("unexpected S3 cache config: %+v", options)
			}
			if options.CacheIntakeSealsOnly != (tc.name == "intake-seal-only cache") {
				t.Fatalf("unexpected S3 seal cache admission: %+v", options)
			}
			if tc.name == "parallel ranges" && options.QueryReadWorkers != 4 {
				t.Fatalf("unexpected S3 range config: %+v", options)
			}
			if tc.name == "managed catalog" && options.CatalogPrefix != "compact" {
				t.Fatalf("unexpected S3 catalog config: %+v", options)
			}
			if tc.name == "valid" && options.QueryReadWorkers != 0 {
				t.Fatalf("S3 range optimizations enabled by default: %+v", options)
			}
			t.Setenv("AWS_ACCESS_KEY_ID", "")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "")
			app := New("")
			app.Config = cfg
			if err := app.startV2PromReadOnly(); err == nil || !strings.Contains(err.Error(), "AWS_ACCESS_KEY_ID") || app.Carbonserver != nil {
				t.Fatalf("missing credentials reached listener startup: %v", err)
			}
		})
	}
}

func TestPromWritableS3PublicationConfig(t *testing.T) {
	const read = `
[v2.prom-parts-s3]
bucket = "blocks"
region = "us-east-1"
endpoint = "http://127.0.0.1:1"
block-uploads-prefix = "owner-a"
concurrent-puts = 2
`
	root := t.TempDir()
	settings := fmt.Sprintf(`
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
mode = "v2-only"
path = %q
prom-block-upload = true
[v2.prometheus]
listen = "127.0.0.1:0"
`, filepath.Join(root, "owner"))
	conf := filepath.Join(root, "carbon.conf")
	for _, tc := range []struct{ name, config, wantError string }{
		{"enabled", settings + read, ""},
		{"missing S3", settings, "requires v2.prom-parts-s3"},
		{"disabled with S3", strings.Replace(settings, "prom-block-upload = true", "prom-block-upload = false", 1) + read, "requires v2.prom-block-upload"},
		{"invalid prefix", settings + strings.Replace(read, "owner-a", "other/owner", 1), "block-uploads-prefix"},
		{"invalid slots", settings + strings.Replace(read, "concurrent-puts = 2", "concurrent-puts = 17", 1), "concurrent-puts"},
		{"read-only refresh option", settings + read + "refresh-interval = '1s'\n", "without a refresh interval"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(conf, []byte(tc.config), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := ReadConfig(conf)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("config error = %v, want %q", err, tc.wantError)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Setenv("AWS_ACCESS_KEY_ID", "")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "")
			app := New("")
			app.Config = cfg
			if err := app.startV2PromWritable(t.Context()); err == nil || !strings.Contains(err.Error(), "AWS_ACCESS_KEY_ID") {
				t.Fatalf("unexpected owner startup without explicit credentials: %v", err)
			}
			if _, err := os.Stat(cfg.V2.Path); !os.IsNotExist(err) {
				t.Fatalf("owner root touched without credentials: %v", err)
			}
		})
	}
}
