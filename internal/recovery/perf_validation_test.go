package recovery

import (
	"runtime"
	"runtime/metrics"
	"strings"
	"testing"
)

// spec: Recovery record validation fans out work on a million-record input without starting more workers than execution threads, nonempty ranges, or its 32-worker CPU budget.
func TestPerfRecoveryValidationWorkers(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(0))
	counts := []metrics.Sample{{Name: "/sched/goroutines-created:goroutines"}}
	created := func() uint64 {
		metrics.Read(counts)
		return counts[0].Value.Uint64()
	}
	for _, fixture := range []struct {
		name                     string
		records, recordsPerRange uint64
		threads                  int
		lower, upper             uint64
	}{
		{"default", 1_000_000, 0, 8, 2, 8},
		{"cpu allowance", 64, 1, 4, 2, 4},
		{"worker ceiling", 64, 1, 48, 2, 32},
		{"few ranges", 3, 1, 48, 2, 3},
		{"one range", 1, 1, 48, 0, 0},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			runtime.GOMAXPROCS(fixture.threads)
			index := &Index{recordCounts: [2]uint64{fixture.records, 0}, data: make([]byte, fixture.records*recordSize)}
			runtime.GC()
			before := created()
			var err error
			if fixture.recordsPerRange == 0 {
				err = index.validateRecords()
			} else {
				err = index.validateRecordsWithRangeSize(fixture.recordsPerRange)
			}
			workers := created() - before
			if err == nil || !strings.Contains(err.Error(), "invalid recovery record chain") {
				t.Fatalf("failed to detect malformed records: %v", err)
			}
			if workers < fixture.lower || workers > fixture.upper {
				t.Fatalf("validation started %d goroutines, budget [%d, %d]", workers, fixture.lower, fixture.upper)
			}
		})
	}
}
