package v2read

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

type faultSnapshot struct {
	snapshot
	source string
	cause  error
}

type archiveScanCounter struct {
	snapshot
	partitions []int64
}

func (s *archiveScanCounter) ScanMetricArchive(_ context.Context, scope v2part.Scope, _ uint64, _ uint32, _ []v2part.SlotRange, _ func(v2core.ArchiveCell) error) error {
	s.partitions = append(s.partitions, scope.Partition)
	return nil
}

// spec: A nonempty native archive scan spanning 3 monthly partitions skips the 1 partition older than the requested start.
func TestPerfNativeArchivePartitionPruning(t *testing.T) {
	month := func(month time.Month) int64 {
		return time.Date(2026, month, 1, 0, 0, 0, 0, time.UTC).Unix()
	}
	count := &archiveScanCounter{}
	reader := Reader{shards: map[uint16][]v2part.Scope{0: {
		{Partition: v2part.MonthPartition(month(time.January))},
		{Partition: v2part.MonthPartition(month(time.February))},
		{Partition: v2part.MonthPartition(month(time.March))},
	}}}
	metric := Metric{ID: 1, Policy: sealrollup.Config{Archives: []sealrollup.Archive{{Step: 1, Count: 10}}}}
	if _, _, err := reader.archiveWinners(t.Context(), count, "series", metric, 0, month(time.February), 1, month(time.March)); err != nil {
		t.Fatal(err)
	}
	want := []int64{v2part.MonthPartition(month(time.February)), v2part.MonthPartition(month(time.March))}
	if !slices.Equal(count.partitions, want) {
		t.Fatalf("visited partitions %v, want %v", count.partitions, want)
	}
}

func (s faultSnapshot) failure(source string) error {
	if s.source == source {
		return s.cause
	}
	return nil
}

func (s faultSnapshot) PackedID(v2part.Group, string) (uint64, bool, error) {
	return 1, true, s.failure("snapshot")
}

func (s faultSnapshot) LookupApplicationPolicy(uint64) (v2core.ApplicationPolicy, bool, error) {
	return v2core.ApplicationPolicy{}, false, s.failure("policy")
}

func (s faultSnapshot) ScanMetricArchive(context.Context, v2part.Scope, uint64, uint32, []v2part.SlotRange, func(v2core.ArchiveCell) error) error {
	return s.failure("archive")
}

func (s faultSnapshot) ScanMetricRollup(context.Context, uint64, uint32, []v2part.SlotRange, func(v2core.ArchiveCell) error) (int64, error) {
	return 0, s.failure("rollup")
}

func TestNativeReadSourceErrors(t *testing.T) {
	failed := errors.New("source failure")
	m := Metric{ID: 1, Policy: sealrollup.Config{Archives: []sealrollup.Archive{
		{Step: 1, Count: 10}, {Step: 2, Count: 20},
	}}}
	const name = "fixture.series"
	for _, source := range []string{"snapshot", "policy", "archive", "rollup"} {
		t.Run(source, func(t *testing.T) {
			r := Reader{
				snapshot: faultSnapshot{source: source, cause: failed},
				shards:   map[uint16][]v2part.Scope{0: {{Partition: 1}}},
			}
			var err error
			switch source {
			case "snapshot", "policy":
				_, err = r.Info(t.Context(), name)
			case "archive":
				_, err = r.fetchResolved(t.Context(), r.snapshot, name, m, 95, 98, 100)
			case "rollup":
				_, err = r.fetchResolved(t.Context(), r.snapshot, name, m, 75, 85, 100)
			}
			if !errors.Is(err, failed) || !strings.HasPrefix(err.Error(), source+" \""+name+"\"") {
				t.Fatalf("got %v, want %s error wrapping %v", err, source, failed)
			}
		})
	}
}
