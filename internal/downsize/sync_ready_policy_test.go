package downsize

import (
	"bufio"
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type readyPolicyProbe struct {
	syncReadyBackend
	read func(context.Context, string, []string) (map[string]readyPolicy, error)
}

func (b readyPolicyProbe) Policies(ctx context.Context, store string, names []string) (map[string]readyPolicy, error) {
	return b.read(ctx, store, names)
}

// spec: Standalone READY reads 4 single-name policy batches concurrently while applying the results in catalog order.
func TestPerfReadyPolicyWalkAppliesInCatalogOrder(t *testing.T) {
	t.Parallel()
	const workers = 4
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var started atomic.Int32
	release := make(chan struct{})
	b := readyPolicyProbe{read: func(ctx context.Context, _ string, names []string) (map[string]readyPolicy, error) {
		if started.Add(1) == workers {
			close(release)
		}
		select {
		case <-release:
			return map[string]readyPolicy{names[0]: {Aggregation: "average"}}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	const catalog = "a\t1\t1\nb\t1\t1\nc\t1\t1\nd\t1\t1\ne\t1\t1\n"
	var applied []string
	err := walkReadyPolicies(ctx, syncOptions{batch: 1, streams: workers}, b,
		bufio.NewScanner(strings.NewReader(catalog)),
		func(string, uint64) bool { return true },
		func(batch readyPolicyBatch) { applied = append(applied, batch.names[0]) })
	if err != nil || strings.Join(applied, "") != "abcde" {
		t.Fatalf("applied=%v err=%v", applied, err)
	}
}

func BenchmarkReadyPolicyWalkScale(b *testing.B) {
	const names = 1_024_000
	var catalog strings.Builder
	for i := range names {
		fmt.Fprintf(&catalog, "metric.%07d\t1\t1\n", i)
	}
	input := catalog.String()
	backend := readyPolicyProbe{read: func(ctx context.Context, _ string, names []string) (map[string]readyPolicy, error) {
		if err := sleepContext(ctx, time.Millisecond); err != nil {
			return nil, err
		}
		rows := make(map[string]readyPolicy, len(names))
		for _, name := range names {
			rows[name] = readyPolicy{Aggregation: "average"}
		}
		return rows, nil
	}}
	for _, streams := range []int{1, 192} {
		b.Run(fmt.Sprintf("streams=%d", streams), func(b *testing.B) {
			o := syncOptions{to: syncT, from: []string{syncD1}, batch: 500, streams: streams}
			var measured int
			for range b.N {
				err := walkReadyPolicies(context.Background(), o, backend, bufio.NewScanner(strings.NewReader(input)),
					func(string, uint64) bool { return true },
					func(batch readyPolicyBatch) { measured += len(batch.names) })
				if err != nil {
					b.Fatal(err)
				}
			}
			if measured != names*b.N {
				b.Fatalf("walked %d names, want %d", measured, names*b.N)
			}
			b.ReportMetric(0, "ns/op")
			b.ReportMetric(float64(measured)/b.Elapsed().Seconds(), "names/s")
		})
	}
}
