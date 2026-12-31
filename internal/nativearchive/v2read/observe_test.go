package v2read

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

type observationSnapshot struct{ snapshot }

func (observationSnapshot) PackedID(_ v2part.Group, name string) (uint64, bool, error) {
	return 1, name == "owned", nil
}

func (observationSnapshot) LookupApplicationPolicy(uint64) (v2core.ApplicationPolicy, bool, error) {
	return v2core.ApplicationPolicy{}, true, nil
}

func TestReadObservation(t *testing.T) {
	r := Reader{snapshot: observationSnapshot{}}
	err := r.WithFetch(t.Context(), func(fetch FetchFunc) error {
		if _, err := fetch("owned", 2, 1, 10); !errors.Is(err, ErrRange) {
			t.Fatalf("owned name with invalid bounds: %v", err)
		}
		if _, err := fetch("absent", 1, 2, 10); !errors.Is(err, ErrNotFound) {
			t.Fatalf("absent name returned %v", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := r.Fetch(ctx, "owned", 1, 2, 10); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled fetch returned %v", err)
	}
	got := r.Observation()
	if got.Calls != 2 || got.Errors != 1 || got.Hits != 1 || got.Misses != 1 {
		t.Fatalf("read observation = %+v", got)
	}
	var counts readCounters
	counts.observe(56*time.Millisecond, nil)
	counts.observe(2*time.Microsecond, context.Canceled)
	if counts.calls.Load() != 2 || counts.errors.Load() != 1 || counts.nanoseconds.Load() != 56_002_000 {
		t.Fatal("read duration used the wrong unit or omitted canceled work")
	}
}
