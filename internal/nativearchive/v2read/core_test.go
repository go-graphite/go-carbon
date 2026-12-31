package v2read

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

type faultSnapshot struct {
	snapshot
	source string
	cause  error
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
