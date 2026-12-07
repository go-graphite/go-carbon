package carbonserver

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
)

// A slow storage reader must not keep a canceled render's entire worker pool
// queued for store admission. Leave every slot occupied until after the render
// has returned, so completing a storage read cannot hide lost cancellation.
func TestRenderCancellationReleasesQueuedWorkers(t *testing.T) {
	t.Parallel()
	for _, count := range []int{1, 12} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			t.Parallel()
			l, files, leafs := fetchWorkersFixtureOnFS(t, count, "/store", vfs.NewMem())
			l.maxFetchDataGoroutines = 3
			l.maxMetricsRendered = count
			db := l.getMetricStore()
			held := fillReadSlots(t, db, files[0])
			if len(held) == 0 {
				t.Fatal("fixture did not occupy store read slots")
			}
			done := make(chan struct{})
			defer func() {
				for _, release := range held {
					release()
				}
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("render did not exit after releasing storage")
				}
			}()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			go func() {
				l.fetchTargets(ctx, protoV2Format,
					map[timeRange][]target{{from: 1789999872, until: 1790000000}: {{Name: "fetch.*"}}},
					map[string]globs{"fetch.*": {Files: files, Leafs: leafs}}, func(response) { t.Error("canceled render emitted data") })
				close(done)
			}()
			awaitQueuedRead(t, db)
			cancel()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Error("canceled render still waiting for occupied read slots")
			}
		})
	}
}
