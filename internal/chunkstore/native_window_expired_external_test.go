package chunkstore_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"reflect"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
)

func TestNativeWindowExpiredServingDifferential(t *testing.T) {
	ctx := context.Background()
	for _, continuation := range []bool{false, true} {
		for _, combine := range []bool{false, true} {
			t.Run(fmt.Sprintf("continuation=%v/combine=%v", continuation, combine), func(t *testing.T) {
				donorNow, unclippedNow := int64(1290), int64(1290)
				donorClock := func() time.Time { return time.Unix(donorNow, 0) }
				unclippedClock := func() time.Time { return time.Unix(unclippedNow, 0) }
				targetClock := func() time.Time { return time.Unix(1350, 0) }
				donor := windowStore(t, continuation, donorClock)
				unclipped := windowStore(t, continuation, unclippedClock)
				target := windowStore(t, continuation, targetClock)
				cfg := store.MetricConfig{
					Name: "window.expiry", AggregationMethod: store.Sum,
					Retentions: []store.Retention{{Step: 10, Count: 10}, {Step: 60, Count: 10}},
				}
				snapshot := func(fine, coarse []store.Point) store.Snapshot {
					return store.Snapshot{Metadata: store.Metadata{MetricConfig: cfg}, Archives: []store.Archive{
						{Retention: cfg.Retentions[0], Points: fine},
						{Retention: cfg.Retentions[1], Points: coarse},
					}}
				}
				seedWindowSnapshot(t, donor, snapshot(
					[]store.Point{{Timestamp: 1200, Value: 1}, {Timestamp: 1250, Value: 2}, {Timestamp: 1290, Value: math.Copysign(0, -1)}},
					[]store.Point{{Timestamp: 1200, Value: 3}, {Timestamp: 1260, Value: 4}},
				), continuation, donorClock)
				if combine {
					survivor := snapshot(
						[]store.Point{{Timestamp: 1290, Value: 42}},
						[]store.Point{{Timestamp: 1200, Value: 43}, {Timestamp: 1260, Value: 44}},
					)
					seedWindowSnapshot(t, target, survivor, continuation, targetClock)
					seedWindowSnapshot(t, unclipped, survivor, continuation, unclippedClock)
				}
				pin, err := donor.PinNativeSource()
				if err != nil {
					t.Fatal(err)
				}
				defer pin.Close()
				w := &store.NativeWindow{From: 1190, Until: 1320}
				request := windowRange([]string{cfg.Name}, w)
				request.Combine = combine
				var frozen, current bytes.Buffer
				if err := pin.WriteWindow(ctx, request.Names, &frozen, w); err != nil {
					t.Fatal(err)
				}
				donorNow = targetClock().Unix()
				if err := pin.WriteWindow(ctx, request.Names, &current, w); err != nil {
					t.Fatal(err)
				}
				if current.Len() >= frozen.Len() {
					t.Fatalf("donor cutoff did not shrink payload: %d >= %d", current.Len(), frozen.Len())
				}
				wantReceipt, err := unclipped.NativeImport(ctx, request, bytes.NewReader(frozen.Bytes()))
				if err != nil {
					t.Fatal(err)
				}
				gotReceipt, err := target.NativeImport(ctx, request, bytes.NewReader(frozen.Bytes()))
				if err != nil {
					t.Fatal(err)
				}
				if gotReceipt.Identity != wantReceipt.Identity || gotReceipt.Digest != wantReceipt.Digest ||
					gotReceipt.Bytes != wantReceipt.Bytes || !bytes.Equal(gotReceipt.Copied, wantReceipt.Copied) ||
					gotReceipt.CopiedCount != 1 || gotReceipt.DeferredCount != 0 {
					t.Fatal(gotReceipt, wantReceipt)
				}
				before, err := unclipped.Snapshot(ctx, cfg.Name)
				if err != nil || len(before.Archives[0].Points) != 3 {
					t.Fatal(before, err)
				}
				after, err := target.Snapshot(ctx, cfg.Name)
				if err != nil || len(after.Archives[0].Points) != 1 || after.Archives[0].Points[0].Timestamp != 1290 {
					t.Fatal(after, err)
				}

				unclippedNow = targetClock().Unix()
				for _, from := range []int{1190, 1250} { // Coarse view, then fine view at the cutoff.
					want, err := unclipped.Fetch(ctx, cfg.Name, from, int(w.Until))
					if err != nil {
						t.Fatal(err)
					}
					got, err := target.Fetch(ctx, cfg.Name, from, int(w.Until))
					if err != nil || got == nil || want == nil || got.Step != want.Step ||
						got.FromTime != want.FromTime || got.UntilTime != want.UntilTime ||
						len(got.Values) != len(want.Values) {
						t.Fatal(got, want, err)
					}
					for i, value := range want.Values {
						if math.Float64bits(got.Values[i]) != math.Float64bits(value) {
							t.Fatalf("fetch at %d slot %d: %016x != %016x", from, i, math.Float64bits(got.Values[i]), math.Float64bits(value))
						}
					}
				}
				wantDigest, err := unclipped.SumDigest(ctx, cfg.Name, int(w.From), int(w.Until))
				if err != nil {
					t.Fatal(err)
				}
				gotDigest, err := target.SumDigest(ctx, cfg.Name, int(w.From), int(w.Until))
				if err != nil || !reflect.DeepEqual(gotDigest, wantDigest) {
					t.Fatal(gotDigest, wantDigest, err)
				}
			})
		}
	}
}

func TestNativeWindowExpiredOnlyStillCompletes(t *testing.T) {
	ctx := context.Background()
	donorClock := func() time.Time { return time.Unix(1200, 0) }
	targetClock := func() time.Time { return time.Unix(1300, 0) }
	for _, continuation := range []bool{false, true} {
		t.Run(fmt.Sprintf("continuation=%v", continuation), func(t *testing.T) {
			donor := windowStore(t, continuation, donorClock)
			target := windowStore(t, continuation, targetClock)
			r := store.Retention{Step: 10, Count: 10}
			cfg := store.MetricConfig{Name: "window.expired", AggregationMethod: store.Sum, Retentions: []store.Retention{r}}
			seedWindowSnapshot(t, donor, store.Snapshot{Metadata: store.Metadata{MetricConfig: cfg},
				Archives: []store.Archive{{Retention: r, Points: []store.Point{{Timestamp: 1200, Value: 1}}}},
			}, continuation, donorClock)
			pin, err := donor.PinNativeSource()
			if err != nil {
				t.Fatal(err)
			}
			defer pin.Close()
			w := &store.NativeWindow{From: 1190, Until: 1210}
			request := windowRange([]string{cfg.Name}, w)
			request.Combine = true
			var wire bytes.Buffer
			if err := pin.WriteWindow(ctx, request.Names, &wire, w); err != nil {
				t.Fatal(err)
			}
			receipt, err := target.NativeImport(ctx, request, &wire)
			if err != nil || receipt.CopiedCount != 1 || receipt.DeferredCount != 0 {
				t.Fatal(receipt, err)
			}
			got, err := target.Snapshot(ctx, cfg.Name)
			if err != nil || len(got.Archives[0].Points) != 0 {
				t.Fatal(got, err)
			}
			replay, err := target.NativeImport(ctx, request, nil)
			if err != nil || !reflect.DeepEqual(replay, receipt) {
				t.Fatal(replay, receipt, err)
			}
		})
	}
}
