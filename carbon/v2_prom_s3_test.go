package carbon

import (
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
			if !cfg.promReadOnly() || options.Bucket != "example-metrics" || options.Client.Region != "us-east-1" ||
				!options.Client.PathStyle || options.ConcurrentGets != 4 || options.StartupTimeout != 4*time.Minute ||
				options.RequestTimeout != 20*time.Second || options.Manifests["sample"] != strings.Repeat("12", 32) {
				t.Fatalf("unexpected S3 config: %+v", options)
			}
			if tc.name == "disk cache enabled" && (options.CachePath != "/var/cache/go-carbon" || options.CacheBytes != 1048576) {
				t.Fatalf("unexpected S3 cache config: %+v", options)
			}
			if tc.name == "parallel ranges" && options.QueryReadWorkers != 4 {
				t.Fatalf("unexpected S3 range config: %+v", options)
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
