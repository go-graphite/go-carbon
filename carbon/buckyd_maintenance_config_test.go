package carbon

import (
	"os"
	"path/filepath"
	"testing"
)

// spec: Concurrent Buckyd maintenance leaves at least half of a 32-thread host available to foreground work even when every admitted request uses its full worker allowance.
func TestPerfBuckydMaintenanceConcurrencyConfig(t *testing.T) {
	t.Parallel()
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		requests, workers := cfg.Buckyd.MaxMaintenanceRequests, cfg.Buckyd.MaintenanceWorkers
		if requests < 1 || workers < 1 || requests*workers > 16 {
			t.Fatalf("%d requests with %d workers each exceed the 16-worker maintenance envelope or disable maintenance", requests, workers)
		}
	})
	path := filepath.Join(t.TempDir(), "go-carbon.conf")
	if err := os.WriteFile(path, []byte("[buckyd]\nmax-maintenance-requests = 6\nmaintenance-workers = 16\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := ReadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if b := cfg.Buckyd; b.MaxMaintenanceRequests != 6 || b.MaintenanceWorkers != 16 || len(cfg.unknownKeys) != 0 {
		t.Fatalf("configured requests=%d workers=%d unknown=%v", b.MaxMaintenanceRequests, b.MaintenanceWorkers, cfg.unknownKeys)
	}
}
