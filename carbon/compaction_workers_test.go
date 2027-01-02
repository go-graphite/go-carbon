package carbon

import "testing"

// spec: Automatic compaction uses at most half the execution threads on hosts with 8 or more, at most 4 workers on smaller hosts, and never exceeds store capacity.
func TestPerfStoreCompactionWorkersDefault(t *testing.T) {
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		for _, cpus := range []int{1, 8, 32, 64, 192, 384, 1024} {
			workers := storeCompactionWorkers(cfg.Whisper.StoreCompactionWorkers, cpus)
			ceiling := min(64, max(4, cpus/2))
			if workers < 1 || workers > ceiling {
				t.Errorf("%d CPUs allocate %d compaction workers, want 1–%d", cpus, workers, ceiling)
			}
		}
	})
	for _, tc := range []struct{ configured, cpus, want int }{
		{1, 192, 1}, {16, 192, 16}, {64, 8, 64},
	} {
		if got := storeCompactionWorkers(tc.configured, tc.cpus); got != tc.want {
			t.Errorf("storeCompactionWorkers(%d, %d) = %d, want %d", tc.configured, tc.cpus, got, tc.want)
		}
	}
}
