package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestAllReplicas(t *testing.T) {
	const name = "fixture.metric"
	for _, tc := range []struct {
		name        string
		defaultMode bool
		values      [][]float64 // timestamps starting at base, with 0 for a gap
		failed      bool
		mismatch    bool
		supplied    []int64
		requests    []int
		points      []string
	}{
		{
			name: "default accepts first replica", defaultMode: true,
			values: [][]float64{{11, 0}, {0, 22}}, requests: []int{1, 0},
		},
		{
			name:   "second replica fills gap",
			values: [][]float64{{11, 0}, {0, 22}}, requests: []int{1, 1}, supplied: []int64{0, 1},
			points: []string{line(name, 22, base+step)},
		},
		{
			name:   "first value wins and ends search",
			values: [][]float64{{11, 12}, {0, 22}}, requests: []int{1, 0}, supplied: []int64{1, 0},
			points: []string{line(name, 12, base+step)},
		},
		{
			name: "step mismatch", mismatch: true,
			values: [][]float64{{11, 12}, {0, 22}}, requests: []int{1, 1}, supplied: []int64{0, 1},
			points: []string{line(name, 22, base+step)},
		},
		{
			name: "fetch failure", failed: true,
			values: [][]float64{{11, 12}, {0, 22}}, requests: []int{1, 1}, supplied: []int64{0, 1},
			points: []string{line(name, 22, base+step)},
		},
		{
			name:     "three replicas supply distinct points",
			values:   [][]float64{{11, 12, 0, 0}, {0, 22, 23, 0}, {0, 0, 33, 34}},
			requests: []int{1, 1, 1}, supplied: []int64{1, 1, 1},
			points: []string{line(name, 12, base+step), line(name, 23, base+2*step), line(name, 34, base+3*step)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			local := newFake(t)
			local.set(name, base, 1)
			args := []string{
				"--from", fmt.Sprint(base), "--until", fmt.Sprint(base + (len(tc.values[0])-1)*step),
				"--local", local.srv.URL, "--dry-run", "--retries", "0", "--confirm-retries", "0",
				"--replica-rps", "1000", "--confirm-delay", "1ms",
			}
			if !tc.defaultMode {
				args = append(args, "--all-replicas")
			}
			var donors []*fakeServer
			for i, values := range tc.values {
				donor := newFake(t)
				if i == 0 && tc.mismatch {
					donor.step = step / 2
				}
				if i == 0 && tc.failed {
					donor.fail = func([]string, int) int { return http.StatusServiceUnavailable }
				}
				for j, v := range values {
					if v != 0 {
						donor.set(name, int64(base+j*step), v)
					}
				}
				donors = append(donors, donor)
				args = append(args, "--replica", donor.srv.URL)
			}
			o, err := parseFlags(args)
			if err != nil {
				t.Fatal(err)
			}
			dry, err := run(ctx, o, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			if got := local.renders(); len(got) != 1 || !slices.Equal(got[0], []string{name}) {
				t.Fatalf("local discovery requests: %v", got)
			}
			in, localURL := serveFixtureWrites(t, local, len(tc.points))
			o.local, o.ingest, o.dryRun = localURL, in.ln.Addr().String(), false
			write, err := run(ctx, o, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range []report{dry, write} {
				if r.Metrics["fillable_points"] != int64(len(tc.points)) || r.Metrics["step_mismatch"] != 0 {
					t.Fatalf("report: %+v", r)
				}
				for i, d := range donors {
					stats := r.Replicas[d.srv.URL]
					if stats["requests"] != int64(tc.requests[i]) {
						t.Fatalf("replica %d requests: %+v", i, stats)
					}
					got, ok := stats["supplied_points"]
					if ok == tc.defaultMode || ok && got != tc.supplied[i] {
						t.Fatalf("replica %d supplied points: %+v", i, stats)
					}
				}
			}
			slices.Sort(tc.points)
			if got := in.got(); !slices.Equal(got, tc.points) || write.Write["points_attempted"] != int64(len(tc.points)) {
				t.Fatalf("wrote %v, want %v; report: %+v", got, tc.points, write.Write)
			}
		})
	}
}

func TestAllReplicasWithoutLocalSeries(t *testing.T) {
	const name = "fixture.absent"
	local, a, b, c, d := newFake(t), newFake(t), newFake(t), newFake(t), newFake(t)
	a.set(name, base, 1)
	b.step = step / 2
	b.set(name, base+step, 2)
	c.set(name, base, 3)
	c.set(name, base+2*step, 4)
	d.set(name, base, 5)
	namesFile := filepath.Join(t.TempDir(), "names")
	if err := os.WriteFile(namesFile, []byte(name+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	o := testOptions(local, "", a, b, c, d)
	o.allReplicas, o.dryRun, o.lookback, o.namesFile = true, true, 0, namesFile
	o.until = fmt.Sprint(base + 2*step)
	r := runOK(t, o)
	if r.Metrics["fillable_points"] != 2 || r.Metrics["unfilled_metrics"] != 1 ||
		r.Replicas[a.srv.URL]["supplied_points"] != 1 || r.Replicas[b.srv.URL]["supplied_points"] != 0 ||
		r.Replicas[c.srv.URL]["supplied_points"] != 1 || r.Replicas[d.srv.URL]["requests"] != 1 {
		t.Fatalf("report: %+v", r)
	}
}

func TestAllReplicasRingUsesOneLocalBatch(t *testing.T) {
	local := newFake(t)
	donors := []*fakeServer{newFake(t), newFake(t), newFake(t), newFake(t)}
	for i := range 8 {
		name := fmt.Sprintf("fixture.%d", i)
		local.set(name, base-step, 1)
		owner := replicaBucket(name, 2)
		donors[owner].set(name, base, 2)
		donors[owner+2].set(name, base+step, 3)
	}
	o := testOptions(local, "", donors...)
	o.allReplicas, o.dryRun, o.replicaRingSize = true, true, 2
	o.until = fmt.Sprint(base + step)
	r := runOK(t, o)
	if r.Metrics["fillable_points"] != 16 || len(local.renders()) != 1 {
		t.Fatalf("report: %+v; local requests: %v", r, local.renders())
	}
	for i, donor := range donors {
		if len(donor.renders()) != 1 {
			t.Fatalf("replica %d: %v", i, donor.renders())
		}
		for _, name := range donor.renders()[0] {
			if replicaBucket(name, 2) != i%2 {
				t.Fatalf("off-owner request for %s to replica %d", name, i)
			}
		}
	}
}
