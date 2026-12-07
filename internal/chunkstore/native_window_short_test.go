package chunkstore_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/whisperio"
)

func TestNativeWindowSkipShort(t *testing.T) {
	const (
		donorTime = 1796324338
		ownerTime = 1796497138
		now       = 1796593080
		future    = ownerTime + 172800
		threshold = 3 * 86400
	)
	ctx := context.Background()
	clock := func() time.Time { return time.Unix(now, 0) }
	window := &store.NativeWindow{From: 1796200895, Until: 1796496495}
	retentions := []store.Retention{{Step: 1, Count: 172800}, {Step: 60, Count: 4320}, {Step: 3600, Count: 730 * 24}}
	names := []string{"window.absent", "window.clean", "window.protected"}
	cut := int64(donorTime / 3600 * 3600)
	recent := store.Point{Timestamp: 1796496400, Value: math.SmallestNonzeroFloat64}
	equal := store.Point{Timestamp: recent.Timestamp + 1, Value: math.Copysign(0, -1)}
	coarse := []store.Point{{Timestamp: cut, Value: 13}, {Timestamp: cut + 3600, Value: 15}}
	outside := store.Point{Timestamp: ownerTime/3600*3600 + 3600, Value: math.Float64frombits(0x7ff8000000000042)}
	targetCoarse := []store.Point{{Timestamp: cut, Value: math.Inf(1)}, outside}
	minute := []store.Point{{Timestamp: ownerTime/60*60 + 60, Value: 19}}

	snapshot := func(name string, fine, mins, hourly []store.Point) store.Snapshot {
		cfg := store.MetricConfig{Name: name, Retentions: retentions, AggregationMethod: store.Sum}
		return store.Snapshot{Metadata: store.Metadata{MetricConfig: cfg},
			Archives: []store.Archive{{Retention: retentions[0], Points: fine}, {Retention: retentions[1], Points: mins}, {Retention: retentions[2], Points: hourly}}}
	}
	for _, mode := range []string{"chunks", "indexed", "materialized-classic", "compressed", "compressed-v7-sidecar"} {
		t.Run(mode, func(t *testing.T) {
			continuation := mode != "chunks"
			donor := windowStore(t, continuation, clock)
			for _, name := range names {
				snap := snapshot(name, []store.Point{{Timestamp: donorTime, Value: 7}, recent}, []store.Point{{Timestamp: cut, Value: 11}}, coarse)
				seedWindowSnapshot(t, donor, snap, continuation, clock)
			}
			targets := make([]*store.Store, 2)
			for i := range targets {
				if mode == "materialized-classic" || mode == "compressed-v7-sidecar" {
					opts := store.Options{ExactBlocks: true, Now: clock, CacheSize: 1 << 20, MemTableSize: 1 << 20,
						Continuation: &whisperio.ContinuationCodec{}, TimeBuckets: mode == "compressed-v7-sidecar"}
					if mode == "materialized-classic" {
						opts.Continuation = windowOracleCodec{&whisperio.ContinuationCodec{}}
					}
					target, err := store.Open("/short", opts.WithFS(vfs.NewMem()))
					if err != nil {
						t.Fatal(err)
					}
					target.StopBackground()
					t.Cleanup(func() {
						if err := target.Close(); err != nil {
							t.Error(err)
						}
					})
					targets[i] = target
				} else {
					targets[i] = windowStore(t, continuation, clock)
				}
				for j, name := range names[1:] {
					owner := int64(ownerTime + j*172800)
					fine := []store.Point{equal, {Timestamp: owner, Value: float64(j + 1)}}
					if strings.HasPrefix(mode, "compressed") && j == 0 {
						if _, err := targets[i].Create(ctx, snapshot(name, nil, nil, nil).Metadata.MetricConfig); err != nil {
							t.Fatal(err)
						}
						if mode == "compressed-v7-sidecar" {
							for ts := owner - 600; ts < owner; ts++ {
								fine = append(fine, store.Point{Timestamp: ts, Value: 1})
							}
						}
						if err := targets[i].UpdateMany(ctx, name, fine); err != nil {
							t.Fatal(err)
						}
						if mode == "compressed-v7-sidecar" {
							if err := targets[i].UpdateMany(ctx, name, []store.Point{{Timestamp: recent.Timestamp - 3000, Value: 7}}); err != nil {
								t.Fatal(err)
							}
							if sidecars := targets[i].Sidecars(); sidecars.Count != 1 || sidecars.Points < 1 {
								t.Fatal("fixture is missing a sidecar", sidecars)
							}
						}
					} else {
						seedWindowSnapshot(t, targets[i], snapshot(name, fine, minute, targetCoarse), continuation, clock)
					}
				}
			}
			snap := func(s *store.Store, name string) store.Snapshot {
				t.Helper()
				got, err := s.Snapshot(ctx, name)
				if err != nil {
					t.Fatal(err)
				}
				return got
			}
			rawShort := func(s *store.Store, name string) map[string][]byte {
				t.Helper()
				records, err := s.ExportTransfer(ctx, []string{name})
				if err != nil {
					t.Fatal(err)
				}
				got := map[string][]byte{}
				for _, kv := range records[0].Keys {
					k := kv.Key
					if continuation {
						if len(k) > 5 && k[0] == 'T' {
							k = k[5:]
						}
						if (len(k) != 16 && len(k) != 20) || k[0] != 'f' || !bytes.ContainsRune([]byte("parRbc"), rune(k[9])) ||
							binary.BigEndian.Uint16(k[10:12]) >= 2 {
							continue
						}
						got[string(kv.Key[:len(kv.Key)-len(k)])+string(k[9:])] = kv.Value
					} else if binary.BigEndian.Uint16(k) < 2 {
						got[string(k)] = kv.Value
					}
				}
				return got
			}
			sidecarsBefore := targets[1].Sidecars()
			before := snap(targets[1], names[1])
			protected := snap(targets[1], names[2])
			beforeRaw, protectedRaw := rawShort(targets[1], names[1]), rawShort(targets[1], names[2])
			pin, err := donor.PinNativeWindowSource()
			if err != nil {
				t.Fatal(err)
			}
			defer pin.Close()
			var wire bytes.Buffer
			if err := pin.WriteWindow(ctx, names, &wire, window); err != nil {
				t.Fatal(err)
			}
			request := windowRange(names, window)
			legacy, err := targets[0].NativeImport(ctx, request, bytes.NewReader(wire.Bytes()))
			if err != nil || legacy.CopiedCount != 2 || legacy.DeferredCount != 1 || len(legacy.ShortRetentionSkipped) != 0 {
				t.Fatal(legacy, err)
			}
			legacyJSON, err := json.Marshal(legacy)
			if err != nil {
				t.Fatal(err)
			}
			replay, err := targets[0].NativePullImport(ctx, request, nil, threshold)
			if err != nil || !reflect.DeepEqual(replay, legacy) || bytes.Contains(legacyJSON, []byte("ShortRetentionSkipped")) {
				t.Fatal("legacy receipt changed", replay, err)
			}
			interrupted := errors.New("stop after staging")
			targets[1].NativeCombineHookForTest(func(stage string) error {
				if stage == "combine-prepared" {
					return interrupted
				}
				return nil
			})
			if _, err := targets[1].NativePullImport(ctx, request, bytes.NewReader(wire.Bytes()), threshold); !errors.Is(err, interrupted) {
				t.Fatal(err)
			}
			targets[1].NativeCombineHookForTest(nil)
			receipt, ok, err := targets[1].ResumeNativeCombine(ctx, request)
			if err != nil || !ok || !reflect.DeepEqual(receipt.ShortRetentionSkipped, []int{2, 2}) || receipt.Bytes != legacy.Bytes || receipt.CopiedCount != 3 || receipt.DeferredCount != 0 {
				t.Fatal(receipt, ok, err)
			}
			if err := receipt.Validate(); err != nil {
				t.Fatal(err)
			}
			t.Logf("copied %d -> %d, deferred %d -> %d, wire %d -> %d", legacy.CopiedCount, receipt.CopiedCount, legacy.DeferredCount, receipt.DeferredCount, legacy.Bytes, receipt.Bytes)
			for _, name := range names[:2] {
				want, got := snap(targets[0], name), snap(targets[1], name)
				if name != names[0] {
					copy(want.Archives[:2], before.Archives[:2])
				}
				if err := store.EqualSnapshots(want, got); err != nil {
					t.Fatal(name, err)
				}
			}
			protected.Archives[2].Points = []store.Point{coarse[0], coarse[1], outside}
			if err := store.EqualSnapshots(protected, snap(targets[1], names[2])); err != nil {
				t.Fatal(err)
			}
			if mode == "compressed-v7-sidecar" {
				if sidecars := targets[1].Sidecars(); sidecars.Count != 1 || sidecars.Points != sidecarsBefore.Points-1 {
					t.Fatal("only the combined hourly sidecar cell should be materialized", sidecarsBefore, sidecars)
				}
			}
			if !reflect.DeepEqual(protectedRaw, rawShort(targets[1], names[2])) ||
				!reflect.DeepEqual(beforeRaw, rawShort(targets[1], names[1])) {
				t.Fatal("short-archive storage groups changed")
			}
			// A new plan may skip every archive on an existing name. Its
			// receipt still completes the ordinal without a catalog advance.
			request.Stream = strings.Repeat("5", 64)
			before, err = targets[1].Snapshot(ctx, names[1])
			if err != nil {
				t.Fatal(err)
			}
			all, err := targets[1].NativePullImport(ctx, request, bytes.NewReader(wire.Bytes()), math.MaxUint32)
			if err != nil || all.CopiedCount != len(names) || !reflect.DeepEqual(all.ShortRetentionSkipped, []int{3, 3, 3}) {
				t.Fatal(all, err)
			}
			after := snap(targets[1], names[1])
			if !reflect.DeepEqual(before.Metadata, after.Metadata) {
				t.Fatal("all-short no-op changed the catalog", before.Metadata, after.Metadata)
			}
			if err := store.EqualSnapshots(before, after); err != nil {
				t.Fatal(err)
			}
			if strings.HasPrefix(mode, "compressed") {
				if err := targets[1].UpdateMany(ctx, names[1], []store.Point{{Timestamp: now - 60, Value: 5}}); err != nil {
					t.Fatal("live compressed write after filling long archives", err)
				}
			}
		})
	}
}
