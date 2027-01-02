package carbon

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/go-graphite/go-carbon/cache"
)

func TestQueryCacheCompressionConfig(t *testing.T) {
	t.Parallel()
	if got := NewConfig().Carbonserver.QueryCacheCompression; got != "gzip" {
		t.Fatalf("default query-cache-compression=%q; want gzip", got)
	}
	for _, tt := range []struct {
		value   string
		invalid bool
	}{{"gzip", false}, {"none", false}, {"zstd", true}} {
		t.Run(tt.value, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "go-carbon.conf")
			body := "[carbonserver]\nenabled = true\nquery-cache-compression = \"" + tt.value + "\"\n"
			if err := os.WriteFile(path, []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
			cfg, err := ReadConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			cfg.Whisper.DataDir = t.TempDir()
			if cfg.Carbonserver.QueryCacheCompression != tt.value {
				t.Fatalf("parsed %q; want %q", cfg.Carbonserver.QueryCacheCompression, tt.value)
			}
			app := &App{Config: cfg}
			_, err = app.configureCarbonserver(cache.New())
			if (err != nil) != tt.invalid {
				t.Fatalf("configureCarbonserver=%v; invalid=%t", err, tt.invalid)
			}
		})
	}
}

func TestQueryCacheCanonicalKeysConfig(t *testing.T) {
	if NewConfig().Carbonserver.QueryCacheCanonicalKeys {
		t.Fatal("canonical keys must be opt in")
	}
	path := filepath.Join(t.TempDir(), "go-carbon.conf")
	if err := os.WriteFile(path, []byte("[carbonserver]\nquery-cache-canonical-keys = true\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := ReadConfig(path)
	if err != nil || !cfg.Carbonserver.QueryCacheCanonicalKeys {
		t.Fatalf("config flag was not parsed: %v", err)
	}
}

// spec: The built-in and example render range cache profiles budget at most 64 MiB of retained entries and exclude recent data for at least the configured writeout delay.
func TestPerfQueryRangeCacheConfig(t *testing.T) {
	cfg := NewConfig()
	check := func(profile string) {
		t.Helper()
		size := cfg.Carbonserver.QueryRangeCacheSizeMB
		mutable := cfg.Carbonserver.QueryRangeCacheMutable
		delay := cfg.Cache.WriteoutMaxDelay.Value()
		if size <= 0 || size > 64 || mutable == nil || mutable.Value() < max(time.Second, delay) {
			t.Fatalf("%s range cache budget=%d MiB, exclusion window=%v, writeout delay=%v; want 1–64 MiB and a window covering writeout delay", profile, size, mutable, delay)
		}
	}
	check("built-in")
	if _, err := toml.DecodeFile("../go-carbon.conf.example", cfg); err != nil {
		t.Fatal(err)
	}
	check("example")
}

func TestQueryRangeCacheConfigValidation(t *testing.T) {
	if NewConfig().Carbonserver.QueryRangeCacheEnabled {
		t.Fatal("range caching must be opt-in")
	}
	for _, size := range []int{0, 1} {
		path := filepath.Join(t.TempDir(), "go-carbon.conf")
		body := fmt.Sprintf("[carbonserver]\nenabled = true\nquery-range-cache-enabled = true\nquery-range-cache-size-mb = %d\nquery-range-cache-mutable-window = \"20m\"\n", size)
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
		cfg, err := ReadConfig(path)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Whisper.DataDir = t.TempDir()
		core := cache.New()
		t.Cleanup(core.Stop)
		if _, err := (&App{Config: cfg}).configureCarbonserver(core); (err != nil) != (size == 0) {
			t.Fatalf("size=%d configure err=%v", size, err)
		}
	}
}
