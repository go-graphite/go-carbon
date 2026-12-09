package chunkstore_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/whisperio"
)

func TestNativeWindowExpiredDonorSlot(t *testing.T) {
	const (
		donorTime = 1796324338
		ownerTime = 1796497138
		now       = 1796593080
		future    = ownerTime + 172800
	)
	ctx := context.Background()
	window := &store.NativeWindow{From: 1796200895, Until: 1796496495}
	retentions := []store.Retention{{Step: 1, Count: 172800}, {Step: 3600, Count: 730 * 24}}
	names := []string{"window.expired", "window.future"}
	expired := store.Point{Timestamp: donorTime, Value: math.Float64frombits(4621256167635550208)}
	recent := store.Point{Timestamp: 1796496400, Value: math.SmallestNonzeroFloat64}
	equal := store.Point{Timestamp: recent.Timestamp + 1, Value: math.Copysign(0, -1)}
	owner := store.Point{Timestamp: ownerTime, Value: 1}
	futureOwner := store.Point{Timestamp: future, Value: 2}
	coarse := store.Point{Timestamp: donorTime / 3600 * 3600, Value: 13}
	outside := store.Point{Timestamp: ownerTime/3600*3600 + 3600, Value: math.Float64frombits(0x7ff8000000000042)}

	snapshot := func(name string, fine, hourly []store.Point) store.Snapshot {
		cfg := store.MetricConfig{Name: name, Retentions: retentions, AggregationMethod: store.Sum}
		return store.Snapshot{Metadata: store.Metadata{MetricConfig: cfg},
			Archives: []store.Archive{{Retention: retentions[0], Points: fine}, {Retention: retentions[1], Points: hourly}}}
	}

	for _, mode := range []string{"chunks", "indexed", "materialized-continuation"} {
		t.Run(mode, func(t *testing.T) {
			var clockUnix atomic.Int64
			clockUnix.Store(now)
			clock := func() time.Time { return time.Unix(clockUnix.Load(), 0) }
			continuation := mode != "chunks"
			donor := windowStore(t, continuation, clock)
			var target *store.Store
			if mode == "materialized-continuation" {
				var err error
				opts := store.Options{ExactBlocks: true, Now: clock, CacheSize: 1 << 20, MemTableSize: 1 << 20,
					Continuation: windowOracleCodec{&whisperio.ContinuationCodec{}}}
				target, err = store.Open("/union", opts.WithFS(vfs.NewMem()))
				if err != nil {
					t.Fatal(err)
				}
				target.StopBackground()
				t.Cleanup(func() {
					if err := target.Close(); err != nil {
						t.Error(err)
					}
				})
			} else {
				target = windowStore(t, continuation, clock)
			}
			for _, name := range names {
				snap := snapshot(name, []store.Point{expired, recent, {Timestamp: equal.Timestamp, Value: 27}}, []store.Point{coarse})
				seedWindowSnapshot(t, donor, snap, continuation, clock)
			}
			seedWindowSnapshot(t, target, snapshot(names[0], []store.Point{equal, owner}, []store.Point{outside}), continuation, clock)
			futureSnapshot := snapshot(names[1], []store.Point{equal, futureOwner}, []store.Point{outside})
			seedWindowSnapshot(t, target, futureSnapshot, continuation, clock)
			pin, err := donor.PinNativeWindowSource()
			if err != nil {
				t.Fatal(err)
			}
			defer pin.Close()
			var wire bytes.Buffer
			if err := pin.WriteWindow(ctx, names, &wire, window); err != nil {
				t.Fatal(err)
			}
			var legacyWire bytes.Buffer
			legacyRequest := windowRange(names[1:], window)
			if err := pin.WriteWindow(ctx, legacyRequest.Names, &legacyWire, window); err != nil {
				t.Fatal(err)
			}
			legacyReceipt, err := target.NativeImport(ctx, legacyRequest, &legacyWire)
			if err != nil || legacyReceipt.CopiedCount != 0 || legacyReceipt.DeferredCount != 1 {
				t.Fatal(legacyReceipt, err)
			}
			t.Logf("legacy deferral digest=%s bytes=%d", legacyReceipt.Digest, legacyReceipt.Bytes)
			request := windowRange(names, window)
			receipt, err := target.NativeImport(ctx, request, bytes.NewReader(wire.Bytes()))
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("copied=%d deferred=%d bytes=%d", receipt.CopiedCount, receipt.DeferredCount, receipt.Bytes)
			if err := receipt.Validate(); err != nil {
				t.Fatal(err)
			}
			reason := fmt.Sprintf("window would evict newer out-of-window archive 0 point %d", future)
			if receipt.CopiedCount != 1 || receipt.DeferredCount != 1 || !receipt.IsCopied(0) ||
				len(receipt.Skipped) != 1 || receipt.Skipped[0].Name != names[1] || !strings.Contains(receipt.Skipped[0].Reason, reason) {
				t.Fatal(receipt)
			}
			check := func(want store.Snapshot) {
				t.Helper()
				got, err := target.Snapshot(ctx, want.Metadata.Name)
				if err != nil {
					t.Fatal(err)
				}
				if err := store.EqualSnapshots(want, got); err != nil {
					t.Fatal(err)
				}
			}
			check(snapshot(names[0], []store.Point{recent, equal, owner}, []store.Point{coarse, outside}))
			check(futureSnapshot)

			// This deferral has the same durable representation as on the
			// old receiver. Even when that owner has aged into a valid
			// expiry witness, replay must return the original decision.
			clockUnix.Store(future)
			replay, err := target.NativeImport(ctx, legacyRequest, nil)
			if err != nil || !reflect.DeepEqual(legacyReceipt, replay) {
				t.Fatal("durable receipt changed", replay, err)
			}
			check(futureSnapshot)
			request.Stream = strings.Repeat("4", 64)
			fresh, err := target.NativeImport(ctx, request, bytes.NewReader(wire.Bytes()))
			if err != nil || fresh.CopiedCount != 2 || fresh.DeferredCount != 0 {
				t.Fatal(fresh, err)
			}
			check(snapshot(names[1], []store.Point{recent, equal, futureOwner}, []store.Point{coarse, outside}))

			clockUnix.Store(now)
			var clipped bytes.Buffer
			if err := pin.WriteWindowClipped(ctx, names[:1], &clipped, window); err != nil {
				t.Fatal(err)
			}
			var original bytes.Buffer
			if err := pin.WriteWindow(ctx, names[:1], &original, window); err != nil {
				t.Fatal(err)
			}
			t.Logf("archive wire bytes=%d -> %d", original.Len(), clipped.Len())
			if clipped.Len() >= original.Len() {
				t.Fatal("expired point still exported")
			}
			clippedTarget := windowStore(t, continuation, clock)
			clippedRequest := windowRange(names[:1], window)
			if _, err := clippedTarget.NativeImport(ctx, clippedRequest, &clipped); err != nil {
				t.Fatal(err)
			}
			got, err := clippedTarget.Snapshot(ctx, names[0])
			if err != nil {
				t.Fatal(err)
			}
			want := snapshot(names[0], []store.Point{recent, {Timestamp: equal.Timestamp, Value: 27}}, []store.Point{coarse})
			if err := store.EqualSnapshots(want, got); err != nil {
				t.Fatal(err)
			}
		})
	}
}
