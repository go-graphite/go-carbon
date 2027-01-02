package carbon

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestStoreExpirationConfigDefaultsAndOverrides(t *testing.T) {
	path := filepath.Join(t.TempDir(), "go-carbon.conf")
	if err := os.WriteFile(path, []byte(`[whisper]
storage-backend = "pebble-chunk"
store-expiration = "24h"
store-expiration-file = "/etc/go-carbon/storage-expiration.conf"
store-expiration-check-interval = "15m"
store-expiration-scan-rate = 250
store-expiration-dry-run = true
store-expiration-delete-rate = 50
store-expiration-delete-workers = 3
store-expiration-max-deletes = 500
store-expiration-max-l0-sublevels = 4
store-expiration-max-compaction-debt = 10000000
`), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := ReadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Whisper.StoreExpiration.Value(); got != 24*time.Hour {
		t.Fatalf("expiration = %v, want 24h", got)
	}
	if got := cfg.Whisper.StoreExpirationFilename; got != "/etc/go-carbon/storage-expiration.conf" {
		t.Fatalf("expiration file = %q", got)
	}
	if got := cfg.Whisper.StoreExpirationCheckInterval.Value(); got != 15*time.Minute {
		t.Fatalf("check interval = %v, want 15m", got)
	}
	if !cfg.Whisper.StoreExpirationDryRun || cfg.Whisper.StoreExpirationDeleteWorkers != 3 || cfg.Whisper.StoreExpirationDeleteRate != 50 || cfg.Whisper.StoreExpirationMaxDeletes != 500 || cfg.Whisper.StoreExpirationMaxL0 != 4 || cfg.Whisper.StoreExpirationMaxDebt != 10_000_000 {
		t.Fatal("expiration safety overrides were not loaded")
	}
	if got := cfg.Whisper.StoreExpirationScanRate; got != 250 {
		t.Fatalf("scan rate = %d, want 250", got)
	}
}

// spec: Opt-in shared-store expiration schedules at most one sweep per hour, scans at most 100,000 names per second, and budgets at most 100 deletes per second across its workers.
func TestPerfStoreExpirationConfigDefaults(t *testing.T) {
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		settings := cfg.Whisper
		if settings.StoreExpiration.Value() != 0 || settings.StoreExpirationFilename != "" {
			t.Fatal("expiration enabled without an explicit policy")
		}
		interval, scan := settings.StoreExpirationCheckInterval.Value(), settings.StoreExpirationScanRate
		deletes, workers := settings.StoreExpirationDeleteRate, settings.StoreExpirationDeleteWorkers
		if interval < time.Hour || scan <= 0 || scan > 100_000 || deletes <= 0 || deletes > 100 || workers <= 0 || workers > deletes {
			t.Fatalf("expiration budget: sweep interval=%v scans/s=%d deletes/s=%d workers=%d", interval, scan, deletes, workers)
		}
		if settings.StoreExpirationMaxDeletes <= 0 || settings.StoreExpirationMaxL0 <= 0 || settings.StoreExpirationMaxDebt <= 0 {
			t.Fatal("expiration must retain its per-sweep and storage-pressure guards")
		}
	})
}

func TestStoreExpirationSafetySettingsDoNotEnableExpiration(t *testing.T) {
	now := time.Now()
	app := &App{Config: NewConfig(), MetricStore: expirationTestDB(t, &now)}
	// Even selecting reporting mode must not create an expiration policy.
	app.Config.Whisper.StoreExpirationDryRun = true
	app.startExpiration()
	if app.expirer != nil {
		app.stopExpiration()
		t.Fatal("safety settings enabled expiration without a TTL or policy")
	}
}

func TestStoreExpirationConfigValidation(t *testing.T) {
	tests := []struct {
		name   string
		change func(*Config)
	}{
		{"negative expiration", func(c *Config) { c.Whisper.StoreExpiration = &Duration{-time.Second} }},
		{"zero check interval", func(c *Config) { c.Whisper.StoreExpirationCheckInterval = &Duration{} }},
		{"negative check interval", func(c *Config) { c.Whisper.StoreExpirationCheckInterval = &Duration{-time.Second} }},
		{"zero delete workers", func(c *Config) { c.Whisper.StoreExpirationDeleteWorkers = 0 }},
		{"negative delete workers", func(c *Config) { c.Whisper.StoreExpirationDeleteWorkers = -1 }},
		{"zero delete rate", func(c *Config) { c.Whisper.StoreExpirationDeleteRate = 0 }},
		{"negative delete limit", func(c *Config) { c.Whisper.StoreExpirationMaxDeletes = -1 }},
		{"zero L0 limit", func(c *Config) { c.Whisper.StoreExpirationMaxL0 = 0 }},
		{"negative debt limit", func(c *Config) { c.Whisper.StoreExpirationMaxDebt = -1 }},
		{"zero scan rate", func(c *Config) { c.Whisper.StoreExpirationScanRate = 0 }},
		{"negative scan rate", func(c *Config) { c.Whisper.StoreExpirationScanRate = -1 }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := NewConfig()
			cfg.Whisper.StorageBackend = "pebble-chunk"
			tt.change(cfg)
			if err := validateStorageConfig(cfg); err == nil {
				t.Fatal("invalid expiration configuration accepted")
			}
		})
	}
}
