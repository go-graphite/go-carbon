package v2daemon

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/partsformat"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2read"
	"github.com/go-graphite/go-carbon/points"
)

// The future limit refuses a point stamped more than the limit after its
// batch clock, before admission, and keeps everything up to the limit: a kept
// future point is stored, survives a restart, and renders once its time is
// inside the window. Limit 0 keeps every point.
func TestFutureLimitAtIntake(t *testing.T) {
	t.Parallel()
	const clock, limit = int64(1_800_000_000), int64(48 * 3600)
	stream := []struct {
		name string
		ts   int64
	}{
		{"future.now", clock},
		{"future.below", clock + limit - 1},
		{"future.edge", clock + limit},
		{"future.beyond", clock + limit + 1},
		{"future.garbage", 4026531600}, // year 2097
	}
	resolve := func(name string) ([]byte, error) {
		return v2core.EncodeRollupPolicy(v2core.RollupPolicy{Name: partsformat.ID(name), Group: "test", Config: sealrollup.Config{Method: sealrollup.Sum, Archives: []sealrollup.Archive{{Step: 1, Count: 600}, {Step: 60, Count: 600}}}})
	}
	cases := []struct {
		future int64
		text   bool
	}{
		{limit, false}, {limit, true}, {0, false}, {0, true},
	}
	root := t.TempDir()
	r, err := v2read.New(1, 16<<20, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	r.Identities = &v2core.PolicyCatalog{}
	cfg := Config{Layer: 3, Producers: len(cases), Shards: 1, MaxCoreRows: 4096, GroupInterval: time.Hour, SealInterval: time.Hour, PublishInterval: time.Hour, Hooks: v2core.Hooks{Identities: r.Identities, PublishPending: r.PublishPending}}
	s, err := Open(root, cfg)
	if err != nil {
		r.Close()
		t.Fatal(err)
	}
	defer func() {
		r.Close()
		_ = s.Close()
	}()
	all := make(map[string]int64)
	wantStored := make(map[string]int64)
	wantReads := make(map[string]float64)
	for i, tc := range cases {
		// Each intake mode owns its names and producer, so they can share the
		// placement group, one seal and one writable recovery.
		var names, refusedNames []string
		var data []points.Point
		var refused []*FutureTimestampError
		o := &applicationOwner{p: s.Producers[i], resolve: resolve, future: tc.future, reject: func(name string, err error) {
			var f *FutureTimestampError
			if !errors.As(err, &f) {
				t.Errorf("%s: unexpected refusal %v", name, err)
				return
			}
			refused, refusedNames = append(refused, f), append(refusedNames, name)
		}}
		for j, x := range stream {
			name := fmt.Sprintf("%s.text-%t.limit-%d", x.name, tc.text, tc.future)
			value := float64(j + 1)
			names = append(names, name)
			data = append(data, points.Point{Timestamp: x.ts, Value: value})
			all[name] = x.ts
			if tc.future == 0 || j < 3 {
				wantStored[name], wantReads[name] = x.ts, value
			}
		}
		if tc.text {
			var buf []byte
			var ends []int
			for _, n := range names {
				buf = append(buf, n...)
				ends = append(ends, len(buf))
			}
			err = o.AppendBytes(buf, ends, nil, data, nil, clock)
		} else {
			err = o.Append(names, nil, data, nil, clock)
		}
		if err != nil {
			t.Fatal(err)
		}
		if err = o.Drain(); err != nil {
			t.Fatal(err)
		}
		wantRefused := 0
		if tc.future != 0 {
			wantRefused = 2
		}
		if len(refused) != wantRefused {
			t.Fatalf("text=%t limit=%d: refused %d, want %d", tc.text, tc.future, len(refused), wantRefused)
		}
		for j, f := range refused {
			if f.Clock != clock || names[3+j] != refusedNames[j] || stream[3+j].ts != f.Timestamp {
				t.Fatalf("refusal %d: %s %+v", j, refusedNames[j], *f)
			}
		}
	}
	if err = sealDrainedProducers(s); err != nil {
		t.Fatal(err)
	}
	// A kept future point renders once the read clock reaches it.
	reads := make(map[string]float64)
	for name, stamp := range all {
		if err = r.FetchMany(context.Background(), []string{name}, stamp-10, stamp+1, stamp+1, func(_ string, series *v2read.Series) error {
			if i := (stamp - series.From) / series.Step; i >= 0 && int(i) < len(series.Values) && !math.IsNaN(series.Values[i]) {
				reads[name] = series.Values[i]
			}
			return nil
		}); err != nil && !errors.Is(err, v2read.ErrNotFound) {
			t.Fatal(name, err)
		}
	}
	if !maps.Equal(reads, wantReads) {
		t.Fatalf("rendered %v, want %v", reads, wantReads)
	}
	r.Close()
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	// Every accepted point is still stored after a restart.
	cfg.Hooks = v2core.Hooks{}
	reopened, err := Open(root, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	stored := make(map[string]int64)
	snap := reopened.Core.DBs()[0].NewSnapshot()
	defer snap.Close()
	err = v2core.ScanRollups(snap, func(p v2core.RollupPolicy, _ v2core.RollupMetadata, records []sealrollup.Record) error {
		for _, rec := range records {
			if rec.Archive == 0 {
				stored[string(p.Name)] = rec.Sample.Time
			}
		}
		return nil
	})
	if err != nil || !maps.Equal(stored, wantStored) {
		t.Fatalf("stored %v, want %v: %v", stored, wantStored, err)
	}
}
