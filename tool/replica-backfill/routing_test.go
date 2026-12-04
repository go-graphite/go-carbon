package main

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestReplicaRingsRouteOnlyOwnersAndFallback(t *testing.T) {
	local := newFake(t)
	donors := make([]*fakeServer, 8)
	for i := range donors {
		donors[i] = newFake(t)
	}
	var args = []string{"-from", fmt.Sprint(base), "-until", fmt.Sprint(base + step), "-lookback", "0", "-dry-run", "-replica-ring-size", "4", "-replica-rps", "250", "-batch", "100", "-concurrency", "2", "-local", local.srv.URL}
	for _, d := range donors {
		args = append(args, "-replica", d.srv.URL)
	}
	for i := 0; i < 80; i++ {
		name := fmt.Sprintf("metric.%d", i)
		local.set(name, base-step, 1)
		owner := replicaBucket(name, 4)
		donor := owner
		if i%2 == 0 {
			donor += 4
		}
		donors[donor].set(name, base, 42)
	}
	o, err := parseFlags(args)
	if err != nil {
		t.Fatal(err)
	}
	r, err := run(context.Background(), o, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if r.Metrics["fillable_points"] != 80 {
		t.Fatalf("report: %+v", r)
	}
	for i, d := range donors {
		for _, names := range d.renders() {
			for _, name := range names {
				if replicaBucket(name, 4) != i%4 {
					t.Fatalf("off-owner request %s to %d", name, i)
				}
			}
		}
	}
}
func TestReplicaRingSizeValidation(t *testing.T) {
	for _, size := range []string{"-1", "3"} {
		if _, err := parseFlags([]string{"-from", "1", "-replica", "http://a,http://b", "-replica-ring-size", size}); err == nil {
			t.Fatalf("accepted size %s", size)
		}
	}
}
