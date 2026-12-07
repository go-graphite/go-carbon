package chunkstore_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/whisperio"
)

func TestNativeWindowDirectDifferential(t *testing.T) {
	ctx := context.Background()
	clock := func() time.Time { return time.Unix(1400, 0) }
	donor, stock, direct := windowStore(t, true, clock), windowStore(t, true, clock), windowStore(t, true, clock)
	request, wire := mixedNativeWindowFixture(t, clock, donor, stock, direct)
	if err := direct.NativeWindowShadow(ctx, request, bytes.NewReader(wire)); err != nil {
		t.Fatal(err)
	}
	if _, err := direct.NativeReceipt(ctx, request); !errors.Is(err, pebble.ErrNotFound) {
		t.Fatalf("shadow published a receipt: %v", err)
	}
	want, err := stock.NativeImport(ctx, request, bytes.NewReader(wire))
	if err != nil {
		t.Fatal(err)
	}
	got, err := direct.NativeWindowDirectImport(ctx, request, bytes.NewReader(wire))
	if err != nil {
		t.Fatal(err)
	}
	assertDirectWindowReceipt(t, request, stock, direct, want, got)
	for _, name := range request.Names {
		want, wantErr := stock.Snapshot(ctx, name)
		got, gotErr := direct.Snapshot(ctx, name)
		if errors.Is(wantErr, store.ErrNotFound) && errors.Is(gotErr, store.ErrNotFound) {
			continue
		}
		if err := errors.Join(wantErr, gotErr, store.EqualSnapshots(want, got)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	stats := direct.NativeWindowStats()
	if stats.Ranges != 1 || stats.Complete != 6 || stats.StockNames != 12 || stats.ShadowRanges != 1 ||
		len(got.Tables) != 0 || got.CopiedCount != 30 || len(got.Skipped) != 18 || len(got.WindowSkipped) == 0 {
		t.Fatalf("mixed path coverage: stats=%+v copied=%d skips=%+v boundary=%+v", stats, got.CopiedCount, got.Skipped, got.WindowSkipped)
	}
	t.Logf("%d names, %d per-name fallbacks, %d boundary omissions, %d skips", len(request.Names), stats.StockNames, len(got.WindowSkipped), len(got.Skipped))
}

func mixedNativeWindowFixture(t *testing.T, clock func() time.Time, donor *store.Store, targets ...*store.Store) (store.NativeRange, []byte) {
	t.Helper()
	ctx := context.Background()
	window := &store.NativeWindow{From: 1015, Until: 1255}
	var names []string
	var pending = make(map[string]bool)
	for _, target := range targets {
		target.SetTransferPending(func(name string) bool { return pending[name] })
	}
	for method := store.Average; method <= store.First; method++ {
		for _, shape := range []string{"absent", "pending", "complete", "partial", "compressed", "protected", "expired", "policy"} {
			name := fmt.Sprintf("window.%s.%s", method, shape)
			names = append(names, name)
			cfg := store.MetricConfig{Name: name, Retentions: []store.Retention{{Step: 10, Count: 30}, {Step: 60, Count: 80}}, AggregationMethod: method, XFilesFactor: 0.5}
			donorFine := []store.Point{
				{Timestamp: 1020, Value: 13},
				{Timestamp: 1190, Value: math.Copysign(0, -1)},
				{Timestamp: 1200, Value: math.SmallestNonzeroFloat64},
				{Timestamp: 1210, Value: math.Inf(-1)},
			}
			targetFine := []store.Point{
				{Timestamp: 1010, Value: math.Float64frombits(0x7ff8000000000042)},
				{Timestamp: 1190, Value: 0},
				{Timestamp: 1200, Value: math.Inf(1)},
				{Timestamp: 1220, Value: math.NaN()},
			}
			coarse := []store.Point{{Timestamp: 1020, Value: 23}, {Timestamp: 1140, Value: 35}, {Timestamp: 1200, Value: 42}}
			if shape == "complete" {
				targetFine = donorFine
			}
			if shape == "protected" {
				targetFine = []store.Point{{Timestamp: 1620, Value: 80}}
			}
			if shape == "expired" {
				targetFine = []store.Point{{Timestamp: 1320, Value: math.SmallestNonzeroFloat64}}
			}
			snap := func(c store.MetricConfig, fine, coarse []store.Point) store.Snapshot {
				return store.Snapshot{Metadata: store.Metadata{MetricConfig: c},
					Archives: []store.Archive{{Retention: c.Retentions[0], Points: fine}, {Retention: c.Retentions[1], Points: coarse}}}
			}
			seedWindowSnapshot(t, donor, snap(cfg, donorFine, coarse), true, clock)
			for _, target := range targets {
				switch shape {
				case "absent":
				case "pending":
					pending[name] = true
				case "compressed":
					if _, err := target.Create(ctx, cfg); err != nil {
						t.Fatal(err)
					}
					if err := target.UpdateMany(ctx, name, []store.Point{{Timestamp: 1300, Value: 27}}); err != nil {
						t.Fatal(err)
					}
				default:
					targetCfg := cfg
					if shape == "policy" {
						targetCfg.XFilesFactor = 0.75
					}
					seedWindowSnapshot(t, target, snap(targetCfg, targetFine, coarse), true, clock)
				}
			}
		}
	}
	// The receipt keeps an ordinal for a source omission as well.
	names = append(names, "window.source-missing")
	return directWindowWire(t, donor, window, names)
}

// The optional artifact lets an exact pre-feature checkout run its normal
// native receipt and snapshot readers against a store written by this test.
func TestNativeWindowDirectDiskFixture(t *testing.T) {
	dir := os.Getenv("NATIVE_WINDOW_TEST_STORE")
	if dir == "" {
		t.Skip("set NATIVE_WINDOW_TEST_STORE to export a downgrade fixture")
	}
	ctx := context.Background()
	clock := func() time.Time { return time.Unix(1400, 0) }
	target, err := store.Open(filepath.Join(dir, "store"), store.Options{
		ExactBlocks: true, Now: clock, SyncInterval: time.Hour,
		CacheSize: 1 << 20, MemTableSize: 1 << 20, Continuation: &whisperio.ContinuationCodec{},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	source := windowStore(t, true, clock)
	request, wire := mixedNativeWindowFixture(t, clock, source, target)
	receipt, err := target.NativeWindowDirectImport(ctx, request, bytes.NewReader(wire))
	if err != nil {
		t.Fatal(err)
	}
	type point struct {
		Timestamp int64
		Bits      uint64
	}
	record := struct {
		Request store.NativeRange
		Receipt store.NativeReceipt
		Points  map[string][][]point
	}{request, receipt, make(map[string][][]point)}
	for _, name := range request.Names {
		snap, err := target.Snapshot(ctx, name)
		if errors.Is(err, store.ErrNotFound) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		archives := make([][]point, len(snap.Archives))
		for i, archive := range snap.Archives {
			for _, p := range archive.Points {
				archives[i] = append(archives[i], point{p.Timestamp, math.Float64bits(p.Value)})
			}
		}
		record.Points[name] = archives
	}
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "expected.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
}

func assertDirectWindowReceipt(t *testing.T, request store.NativeRange, stock, direct *store.Store, want, got store.NativeReceipt) {
	t.Helper()
	ctx := context.Background()
	if err := got.Validate(); err != nil {
		t.Fatal(err)
	}
	if want.Identity != got.Identity || want.NamesSHA256 != got.NamesSHA256 ||
		want.Count != got.Count || want.CopiedCount != got.CopiedCount || want.DeferredCount != got.DeferredCount ||
		want.Digest != got.Digest || want.Bytes != got.Bytes || !bytes.Equal(want.Copied, got.Copied) ||
		!reflect.DeepEqual(want.Skipped, got.Skipped) || !reflect.DeepEqual(want.WindowSkipped, got.WindowSkipped) {
		t.Fatalf("receipt dispositions differ\nstock %+v\ndirect %+v", want, got)
	}
	for i, m := range want.Mappings {
		n := got.Mappings[i]
		if m.Ordinal != n.Ordinal || m.SourceID != n.SourceID ||
			m.SourceGeneration != n.SourceGeneration || m.SourceRevision != n.SourceRevision {
			t.Fatalf("donor mapping differs: %+v %+v", m, n)
		}
		for _, pair := range []struct {
			db      *store.Store
			mapping store.NativeMapping
		}{{stock, m}, {direct, n}} {
			meta, err := pair.db.Metadata(ctx, request.Names[m.Ordinal])
			if err != nil || meta.ID != pair.mapping.TargetID || meta.Generation != pair.mapping.TargetGeneration || meta.Revision != pair.mapping.TargetRevision {
				t.Fatalf("mapping does not name committed catalog version: %+v %+v %v", pair.mapping, meta, err)
			}
		}
	}
}

func directWindowWire(t testing.TB, donor *store.Store, w *store.NativeWindow, names []string) (store.NativeRange, []byte) {
	t.Helper()
	pin, err := donor.PinNativeWindowSource()
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	var wire bytes.Buffer
	if err := pin.WriteWindow(context.Background(), names, &wire, w); err != nil {
		t.Fatal(err)
	}
	return windowRange(names, w), wire.Bytes()
}

func TestNativeWindowDirectCrashAndReplay(t *testing.T) {
	ctx := context.Background()
	clock := func() time.Time { return time.Unix(12000, 0) }
	source := windowStore(t, true, clock)
	windowSeekFixture(t, source, clock, true)
	absent, err := source.Snapshot(ctx, "seek.patch")
	if err != nil {
		t.Fatal(err)
	}
	absent.Metadata.Name = "seek.absent"
	seedWindowSnapshot(t, source, absent, true, clock)
	request, wire := directWindowWire(t, source, &store.NativeWindow{From: 8005, Until: 8305}, []string{"seek.patch", "seek.absent"})
	for _, stage := range []string{"direct-before-commit", "direct-after-commit"} {
		t.Run(stage, func(t *testing.T) {
			fs := vfs.NewStrictMem()
			opts := store.Options{ExactBlocks: true, Now: clock, SyncInterval: time.Hour, CacheSize: 1 << 20, MemTableSize: 1 << 20, Continuation: &whisperio.ContinuationCodec{}}
			open := func() *store.Store {
				db, err := store.Open("/target", opts.WithFS(fs))
				if err != nil {
					t.Fatal(err)
				}
				db.StopBackground()
				return db
			}
			target := open()
			windowSeekFixture(t, target, clock, false)
			before, err := target.Snapshot(ctx, request.Names[0])
			if err != nil {
				t.Fatal(err)
			}
			if err := target.NativeCombineSyncForTest(); err != nil {
				t.Fatal(err)
			}
			crash := errors.New("simulated failure")
			target.NativeCombineHookForTest(func(at string) error {
				if at != stage {
					return nil
				}
				fs.SetIgnoreSyncs(true)
				return crash
			})
			receipt, err := target.NativeWindowDirectImport(ctx, request, bytes.NewReader(wire))
			if !errors.Is(err, crash) {
				t.Fatal(err)
			}
			if err := target.Close(); err != nil {
				t.Fatal(err)
			}
			fs.ResetToSyncedState()
			fs.SetIgnoreSyncs(false)
			target = open()
			defer target.Close()
			if stage == "direct-before-commit" {
				if _, err := target.NativeReceipt(ctx, request); !errors.Is(err, pebble.ErrNotFound) {
					t.Fatalf("receipt survived pre-commit failure: %v", err)
				}
				got, err := target.Snapshot(ctx, request.Names[0])
				if err := errors.Join(err, store.EqualSnapshots(before, got)); err != nil || got.Metadata.Revision != before.Metadata.Revision {
					t.Fatalf("data survived pre-commit failure: %v", err)
				}
				if _, err := target.Snapshot(ctx, "seek.absent"); !errors.Is(err, store.ErrNotFound) {
					t.Fatalf("absent name published before commit: %v", err)
				}
				receipt, err = target.NativeWindowDirectImport(ctx, request, bytes.NewReader(wire))
				if err != nil {
					t.Fatal(err)
				}
			}
			for _, importAgain := range []func(context.Context, store.NativeRange) (store.NativeReceipt, error){
				target.NativeReceipt,
				func(ctx context.Context, r store.NativeRange) (store.NativeReceipt, error) {
					return target.NativeImport(ctx, r, nil)
				},
				func(ctx context.Context, r store.NativeRange) (store.NativeReceipt, error) {
					return target.NativeWindowDirectImport(ctx, r, nil)
				},
			} {
				again, err := importAgain(ctx, request)
				if err != nil || !reflect.DeepEqual(again, receipt) {
					t.Fatalf("durable replay differs: %+v %+v %v", again, receipt, err)
				}
			}
			if meta, err := target.Metadata(ctx, "seek.absent"); err != nil || receipt.CopiedCount != 2 || receipt.Mappings[1].TargetID != meta.ID {
				t.Fatalf("new catalog and receipt did not survive together: %+v %+v %v", meta, receipt, err)
			}
			got, err := target.Snapshot(ctx, request.Names[0])
			if err != nil || got.Metadata.Revision != before.Metadata.Revision+1 {
				t.Fatalf("publication did not advance exactly once: %+v %v", got.Metadata, err)
			}
		})
	}
}

func TestNativeWindowDirectRevisionFence(t *testing.T) {
	ctx := context.Background()
	clock := func() time.Time { return time.Unix(12000, 0) }
	donor, direct, stock := windowStore(t, true, clock), windowStore(t, true, clock), windowStore(t, true, clock)
	windowSeekFixture(t, donor, clock, true)
	for _, target := range []*store.Store{direct, stock} {
		windowSeekFixture(t, target, clock, false)
	}
	request, wire := directWindowWire(t, donor, &store.NativeWindow{From: 8005, Until: 8305}, []string{"seek.patch"})
	fg := []store.Point{{Timestamp: 8110, Value: math.Copysign(0, -1)}, {Timestamp: 10000, Value: 55}}
	for _, target := range []*store.Store{direct, stock} {
		if target == stock {
			if err := target.UpdateMany(ctx, request.Names[0], fg); err != nil {
				t.Fatal(err)
			}
			continue
		}
		direct.NativeCombineHookForTest(func(step string) error {
			if step == "direct-before-reserve" {
				return direct.UpdateMany(ctx, request.Names[0], fg)
			}
			return nil
		})
	}
	if _, err := direct.NativeWindowDirectImport(ctx, request, bytes.NewReader(wire)); !errors.Is(err, store.ErrNativeWindowChanged) {
		t.Fatalf("stale plan was not rejected: %v", err)
	}
	if _, err := direct.NativeReceipt(ctx, request); !errors.Is(err, pebble.ErrNotFound) {
		t.Fatalf("stale plan published receipt: %v", err)
	}
	direct.NativeCombineHookForTest(nil)
	want, err := stock.NativeImport(ctx, request, bytes.NewReader(wire))
	if err != nil {
		t.Fatal(err)
	}
	got, err := direct.NativeWindowDirectImport(ctx, request, bytes.NewReader(wire))
	if err != nil {
		t.Fatal(err)
	}
	assertDirectWindowReceipt(t, request, stock, direct, want, got)
	a, err := stock.Snapshot(ctx, request.Names[0])
	b, err2 := direct.Snapshot(ctx, request.Names[0])
	if err := errors.Join(err, err2, store.EqualSnapshots(a, b)); err != nil {
		t.Fatal(err)
	}
}

func TestNativeWindowDirectRejectsUnvalidatedStream(t *testing.T) {
	ctx := context.Background()
	clock := func() time.Time { return time.Unix(12000, 0) }
	donor, direct := windowStore(t, true, clock), windowStore(t, true, clock)
	windowSeekFixture(t, donor, clock, true)
	request, wire := directWindowWire(t, donor, &store.NativeWindow{From: 8005, Until: 8305}, []string{"seek.patch"})
	for i, input := range [][]byte{wire[:len(wire)-1], append(bytes.Clone(wire), 0)} {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			if _, err := direct.NativeWindowDirectImport(ctx, request, bytes.NewReader(input)); err == nil {
				t.Fatal("invalid source committed")
			}
			if _, err := direct.NativeReceipt(ctx, request); !errors.Is(err, pebble.ErrNotFound) {
				t.Fatal(err)
			}
			if _, err := direct.Metadata(ctx, request.Names[0]); !errors.Is(err, store.ErrNotFound) {
				t.Fatal(err)
			}
			if seq, err := direct.CatalogHighWatermark(ctx); err != nil || seq != 0 {
				t.Fatalf("invalid source consumed an ID: %d %v", seq, err)
			}
		})
	}
}

func TestNativeWindowDirectPendingAtCommit(t *testing.T) {
	ctx := context.Background()
	clock := func() time.Time { return time.Unix(12000, 0) }
	donor, direct := windowStore(t, true, clock), windowStore(t, true, clock)
	windowSeekFixture(t, donor, clock, true)
	request, wire := directWindowWire(t, donor, &store.NativeWindow{From: 8005, Until: 8305}, []string{"seek.patch"})
	var pending bool
	direct.SetTransferPending(func(name string) bool { return pending && name == request.Names[0] })
	direct.NativeCombineHookForTest(func(stage string) error {
		if stage == "direct-before-reserve" {
			pending = true
		}
		return nil
	})
	receipt, err := direct.NativeWindowDirectImport(ctx, request, bytes.NewReader(wire))
	if err != nil || receipt.CopiedCount != 0 || len(receipt.Skipped) != 1 ||
		receipt.Skipped[0].Reason != "target catalog absent with pending writes" {
		t.Fatalf("pending write appeared during planning: %+v %v", receipt, err)
	}
	if seq, err := direct.CatalogHighWatermark(ctx); err != nil || seq != 0 {
		t.Fatalf("pending target consumed an ID: %d %v", seq, err)
	}
}
