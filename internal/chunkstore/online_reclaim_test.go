package chunkstore

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

func onlineFixture(t *testing.T) *Store {
	t.Helper()
	s, _ := openTestStore(t, "/store", Options{fs: vfs.NewMem(), ExactBlocks: true, SyncInterval: time.Hour})
	t.Cleanup(func() { closeTestStore(t, s) })
	createTestMetric(t, s, "live")
	if err := s.db.Set(sequenceKey(), uint64Bytes(200), pebble.Sync); err != nil {
		t.Fatal(err)
	}
	for id := uint64(2); id < 100; id++ {
		key := binary.BigEndian.AppendUint64([]byte("u"), id)
		if err := s.db.Set(key, []byte("orphan"), nil); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func onlineOptions(apply bool) OnlineReclaimOptions {
	return OnlineReclaimOptions{UnreferencedOptions: UnreferencedOptions{From: 1, Below: 100, MinRunIDs: 2, Apply: apply}, MaxIDs: 8, BytesPerSecond: 1 << 40}
}

func finishOnline(t *testing.T, s *Store) OnlineReclaimStatus {
	t.Helper()
	for n := 0; n < 1000; n++ {
		st, err := s.OnlineReclaimStep(context.Background(), false)
		if err != nil {
			t.Fatal(err)
		}
		if st.State == "done" {
			return st
		}
	}
	t.Fatal("did not finish")
	return OnlineReclaimStatus{}
}

func TestOnlineReclaimDryRunBoundsAndCancel(t *testing.T) {
	s := onlineFixture(t)
	ctx := context.Background()
	opt := onlineOptions(false)
	before := dumpStoreKeys(t, s)
	if _, err := s.StartOnlineReclaim(ctx, opt); err != nil {
		t.Fatal(err)
	}
	st, err := s.OnlineReclaimStep(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if st.NextID > 10 {
		t.Fatalf("unbounded step %+v", st)
	}
	if _, err = s.CancelOnlineReclaim(); err != nil {
		t.Fatal(err)
	}
	if _, err = s.OnlineReclaimStep(ctx, false); err == nil {
		t.Fatal("canceled job advanced")
	}
	if _, err = s.OnlineReclaimStep(ctx, true); err != nil {
		t.Fatal(err)
	}
	st = finishOnline(t, s)
	if st.RangesDeleted != 0 {
		t.Fatal(st)
	}
	after := dumpStoreKeys(t, s)
	delete(after, string(onlineReclaimKey))
	if len(before) != len(after) {
		t.Fatalf("dry run changed keys: %d != %d", len(before), len(after))
	}
	for k, v := range before {
		if after[k] != v {
			t.Fatalf("dry run changed %q", k)
		}
	}
	for _, bad := range []OnlineReclaimOptions{{UnreferencedOptions: UnreferencedOptions{Below: 201}}, {UnreferencedOptions: UnreferencedOptions{Below: 100, Margin: 101}}, {UnreferencedOptions: UnreferencedOptions{Below: 100}, MaxIDs: 1 << 34}, {UnreferencedOptions: UnreferencedOptions{Below: 100, CountKeys: true}}} {
		if _, err = s.StartOnlineReclaim(ctx, bad); err == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
}

func TestOnlineReclaimPressure(t *testing.T) {
	s := onlineFixture(t)
	ctx := context.Background()
	if _, err := s.StartOnlineReclaim(ctx, onlineOptions(true)); err != nil {
		t.Fatal(err)
	}
	zero := uint64(0)
	if _, err := s.SetOnlineReclaimRate(ctx, OnlineReclaimRateOptions{BytesPerSecond: &zero}); err != nil {
		t.Fatal(err)
	}
	s.writeStallBegin(pebble.WriteStallBeginInfo{Reason: "test"})
	st, err := s.OnlineReclaimStep(ctx, false)
	if err != nil || st.State != "paused" || st.RangesDeleted != 0 || st.Options.BytesPerSecond != 0 || st.NextID != 1 {
		t.Fatalf("stall %+v %v", st, err)
	}
	s.writeStallEnd()
	if !s.reclaimPressure(-1) {
		t.Fatal("L0 threshold ignored")
	}
	if st = finishOnline(t, s); st.RangesDeleted == 0 {
		t.Fatal("did not resume")
	}
}

func TestOnlineReclaimProtectsReservationsAndDurableReferences(t *testing.T) {
	s := onlineFixture(t)
	ctx := context.Background()
	// File/transfer IDs may be allocated long before they publish. A later
	// allocation moving the watermark does not make that old reservation safe.
	first, err := s.reserveFileMetricIDs(4)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.reserveFileMetricID(); err != nil {
		t.Fatal(err)
	}
	if err = s.db.Set(sequenceKey(), uint64Bytes(500), pebble.Sync); err != nil {
		t.Fatal(err)
	}
	pendingKey := binary.BigEndian.AppendUint64([]byte("u"), first)
	if err = s.db.Set(pendingKey, []byte("staging"), pebble.Sync); err != nil {
		t.Fatal(err)
	}
	// Native/combine reservations predate this process's transient floor.
	refs := map[string]any{"NATIVE/intent/test": nativeIntent{First: 4, Count: 2}, "COMBINE/intent/test": nativeCombineIntent{Receipt: NativeReceipt{FirstID: 8, ReservedIDs: 2}, Origins: []nativeCombineOrigin{{ID: 12}}}, string(nativeCombinePieceKey("test", 0)): nativeCombinePiece{Meta: nativeCombineMetadata(Metadata{ID: 14}), Old: nativeCombineMetadata(Metadata{ID: 15})}}
	for key, v := range refs {
		b, e := json.Marshal(v)
		if e != nil {
			t.Fatal(e)
		}
		if e = s.db.Set([]byte(key), b, pebble.Sync); e != nil {
			t.Fatal(e)
		}
	}
	opt := onlineOptions(true)
	opt.Below = 400
	if _, err = s.StartOnlineReclaim(ctx, opt); err != nil {
		t.Fatal(err)
	}
	// A new name after the snapshot must get a fresh ID above its fence.
	created := createTestMetric(t, s, "new")
	if created.ID <= 500 {
		t.Fatal("allocator reused ID")
	}
	finishOnline(t, s)
	for _, id := range []uint64{4, 5, 8, 9, 12, 14, 15, first} {
		k := binary.BigEndian.AppendUint64([]byte("u"), id)
		_, c, e := s.db.Get(k)
		if e != nil {
			t.Fatalf("reserved ID %d lost: %v", id, e)
		}
		_ = c.Close()
	}
	k := binary.BigEndian.AppendUint64([]byte("u"), uint64(20))
	if _, c, e := s.db.Get(k); !errors.Is(e, pebble.ErrNotFound) {
		if c != nil {
			_ = c.Close()
		}
		t.Fatalf("orphan retained: %v", e)
	}
}

func TestOnlineReclaimPendingCompactionSurvivesRestart(t *testing.T) {
	s := onlineFixture(t)
	ctx := context.Background()
	st, err := s.StartOnlineReclaim(ctx, onlineOptions(true))
	if err != nil {
		t.Fatal(err)
	}
	st.PendingLower = binary.BigEndian.AppendUint64([]byte("u"), uint64(2))
	st.PendingUpper = binary.BigEndian.AppendUint64([]byte("u"), uint64(10))
	st.NextID = 10
	st.RangesDeleted = 1
	b := s.db.NewBatch()
	if err = b.DeleteRange(st.PendingLower, st.PendingUpper, nil); err != nil {
		t.Fatal(err)
	}
	if err = s.saveOnlineReclaim(st, b); err != nil {
		t.Fatal(err)
	}
	_ = b.Close()
	// Drop all volatile job state, exactly as reopening after WAL recovery does.
	s.onlineReclaim.mu.Lock()
	s.onlineReclaim.status.Store(nil)
	s.onlineReclaim.mu.Unlock()
	s.onlineReclaim.live = nil
	st, err = s.OnlineReclaimStep(ctx, false)
	if err != nil || len(st.PendingLower) != 0 || st.NextID != 10 {
		t.Fatalf("pending replay %+v %v", st, err)
	}
}

func TestOnlineReclaimAllSpacesAndShortRuns(t *testing.T) {
	s := onlineFixture(t)
	ctx := context.Background()
	// Split the orphan window with two live catalog references. The single ID
	// between them must survive -min-run-ids=2 in every key space.
	for _, id := range []uint64{3, 5} {
		m := Metadata{MetricConfig: MetricConfig{Name: fmt.Sprintf("keep.%d", id), Retentions: []Retention{{Step: 60, Count: 256}}, AggregationMethod: Average}, ID: id, Generation: 1, Revision: 1}
		v, err := s.encodeCatalog(m)
		if err != nil {
			t.Fatal(err)
		}
		if err = s.db.Set(catalogKey(m.Name), v, pebble.Sync); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []uint64{3, 4, 5, 6, 7} {
		writeGenerationKeys(t, s, Metadata{ID: id, Generation: 1})
	}
	for _, space := range unreferencedSpaces([]uint32{0, 3}) {
		for _, id := range []uint64{3, 4, 5, 6, 7} {
			key := binary.BigEndian.AppendUint64(bytes.Clone(space.prefix), id)
			if err := s.db.Set(append(key, []byte("fixture")...), []byte("value"), nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	before := dumpStoreKeys(t, s)
	if _, err := s.StartOnlineReclaim(ctx, onlineOptions(true)); err != nil {
		t.Fatal(err)
	}
	finishOnline(t, s)
	after := dumpStoreKeys(t, s)
	for _, space := range unreferencedSpaces([]uint32{0, 3}) {
		for _, id := range []uint64{3, 4, 5, 6, 7} {
			prefix := binary.BigEndian.AppendUint64(bytes.Clone(space.prefix), id)
			found := false
			for key, val := range before {
				if bytes.HasPrefix([]byte(key), prefix) {
					found = true
					if id <= 5 {
						if after[key] != val {
							t.Fatalf("protected %q changed", key)
						}
					} else if _, ok := after[key]; ok {
						t.Fatalf("orphan %q survived", key)
					}
				}
			}
			if !found {
				t.Fatalf("missing fixture space %s id %d", space.name, id)
			}
		}
	}
}

func TestOnlineReclaimRateWaitCancel(t *testing.T) {
	s := onlineFixture(t)
	ctx := context.Background()
	if err := s.db.Flush(); err != nil {
		t.Fatal(err)
	}
	opt := onlineOptions(true)
	opt.BytesPerSecond = 1
	if _, err := s.StartOnlineReclaim(ctx, opt); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := s.OnlineReclaimStep(ctx, false); done <- err }()
	deadline := time.Now().Add(time.Second)
	for {
		s.onlineReclaim.mu.Lock()
		active := s.onlineReclaim.cancel != nil
		s.onlineReclaim.mu.Unlock()
		if active {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("step did not start")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := s.CancelOnlineReclaim(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("rate wait did not cancel: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("cancel stuck")
	}
	st, err := s.OnlineReclaimStatus()
	if err != nil || st.RangesDeleted != 0 || st.State != "canceled" {
		t.Fatalf("canceled %+v %v", st, err)
	}
}

func TestOnlineReclaimNonContiguousCombineReservations(t *testing.T) {
	s := onlineFixture(t)
	ctx := context.Background()
	intent := nativeCombineIntent{Receipt: NativeReceipt{Identity: "interleaved"}}
	first, err := s.reserveNativeCombineIDs(&intent, 4)
	if err != nil {
		t.Fatal(err)
	}
	// Ordinary creations/other import reservations may advance the allocator
	// between the raw-input reservation and a prepared combine batch.
	if err = s.db.Set(sequenceKey(), uint64Bytes(400), pebble.Sync); err != nil {
		t.Fatal(err)
	}
	second, err := s.reserveNativeCombineIDs(&intent, 4)
	if err != nil {
		t.Fatal(err)
	}
	if second < first+uint64(intent.Receipt.ReservedIDs) {
		t.Fatal("fixture did not interleave allocations")
	}
	key := binary.BigEndian.AppendUint64([]byte("u"), second)
	if err = s.db.Set(key, []byte("unpublished combine data"), pebble.Sync); err != nil {
		t.Fatal(err)
	}
	if err = s.db.Set(sequenceKey(), uint64Bytes(500), pebble.Sync); err != nil {
		t.Fatal(err)
	}
	opt := onlineOptions(true)
	opt.Below = 450
	if _, err = s.StartOnlineReclaim(ctx, opt); err != nil {
		t.Fatal(err)
	}
	finishOnline(t, s)
	if _, c, err := s.db.Get(key); err != nil {
		t.Fatalf("noncontiguous reservation swept: %v", err)
	} else {
		_ = c.Close()
	}
}

func TestOnlineReclaimByteLimitAndRate(t *testing.T) {
	s := onlineFixture(t)
	ctx := context.Background()
	data := make([]byte, 16<<10)
	random := uint64(123)
	for i := range data {
		random ^= random << 13
		random ^= random >> 7
		random ^= random << 17
		data[i] = byte(random)
	}
	for id := uint64(2); id < 100; id++ {
		key := binary.BigEndian.AppendUint64([]byte("u"), id)
		if err := s.db.Set(key, data, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.db.Flush(); err != nil {
		t.Fatal(err)
	}
	opt := onlineOptions(false)
	opt.MaxIDs = 100
	opt.MaxBytes = 1
	opt.BytesPerSecond = 1 << 40
	if _, err := s.StartOnlineReclaim(ctx, opt); err != nil {
		t.Fatal(err)
	}
	st, err := s.OnlineReclaimStep(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if st.NextID != 3 {
		t.Fatalf("estimated byte bound did not split to one ID: %+v", st)
	}
	if _, err = s.CancelOnlineReclaim(); err != nil {
		t.Fatal(err)
	}
	opt.BytesPerSecond = 1
	if _, err = s.StartOnlineReclaim(ctx, opt); err != nil {
		t.Fatal(err)
	}
	limited, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	began := time.Now()
	st, err = s.OnlineReclaimStep(limited, false)
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(began) < 15*time.Millisecond || st.NextID != 1 {
		t.Fatalf("rate wait did not preserve cursor: %+v elapsed=%s err=%v", st, time.Since(began), err)
	}
}

func TestOnlineReclaimL0Pause(t *testing.T) {
	s := onlineFixture(t)
	ctx := context.Background()
	if err := s.db.Flush(); err != nil {
		t.Fatal(err)
	}
	opt := onlineOptions(true)
	opt.L0Threshold = 1
	if _, err := s.StartOnlineReclaim(ctx, opt); err != nil {
		t.Fatal(err)
	}
	zero := uint64(0)
	if _, err := s.SetOnlineReclaimRate(ctx, OnlineReclaimRateOptions{BytesPerSecond: &zero}); err != nil {
		t.Fatal(err)
	}
	st, err := s.OnlineReclaimStep(ctx, false)
	if err != nil || st.State != "paused" || st.RangesDeleted != 0 || st.NextID != 1 || st.Options.BytesPerSecond != 0 {
		t.Fatalf("L0 pressure ignored: %+v %v", st, err)
	}
}

func TestOnlineReclaimRateCheckpoint(t *testing.T) {
	ctx := context.Background()
	for _, state := range []string{"running", "paused", "canceled"} {
		t.Run(state, func(t *testing.T) {
			s := onlineFixture(t)
			before, err := s.StartOnlineReclaim(ctx, onlineOptions(true))
			if err != nil {
				t.Fatal(err)
			}
			before.State = state
			before.PendingLower, before.PendingUpper = []byte("u/start"), []byte("u/stop")
			if err = s.saveOnlineReclaim(before, nil); err != nil {
				t.Fatal(err)
			}
			ids, size, pace, l0 := uint64(128), uint64(128<<20), uint64(0), int64(8)
			patch := OnlineReclaimRateOptions{MaxIDs: &ids, MaxBytes: &size, BytesPerSecond: &pace, L0Threshold: &l0}
			got, err := s.SetOnlineReclaimRate(ctx, patch)
			if err != nil {
				t.Fatal(err)
			}
			want := before
			want.Options.MaxIDs, want.Options.MaxBytes, want.Options.BytesPerSecond, want.Options.L0Threshold = ids, size, pace, l0
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("changed immutable state: got %+v want %+v", got, want)
			}
			// Reload the synced record without any volatile job state.
			s.onlineReclaim.mu.Lock()
			s.onlineReclaim.status.Store(nil)
			s.onlineReclaim.mu.Unlock()
			s.onlineReclaim.live = nil
			got, err = s.OnlineReclaimStatus()
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("limits not durable: %+v %v", got, err)
			}
			zero, largeIDs, largeBytes, largeRate := uint64(0), uint64(1<<34), uint64(1<<41), uint64(1<<41)
			badL0 := int64(-1)
			for _, invalid := range []OnlineReclaimRateOptions{{MaxIDs: &zero}, {MaxIDs: &largeIDs}, {MaxBytes: &zero}, {MaxBytes: &largeBytes}, {BytesPerSecond: &largeRate}, {L0Threshold: &badL0}} {
				if _, err = s.SetOnlineReclaimRate(ctx, invalid); err == nil {
					t.Fatal("accepted invalid limit")
				}
			}
			got, err = s.OnlineReclaimStatus()
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("invalid patch changed checkpoint: %+v %v", got, err)
			}
		})
	}
}

func TestOnlineReclaimWholeRunAndCancelableFlush(t *testing.T) {
	s := onlineFixture(t)
	ctx := context.Background()
	opt := OnlineReclaimOptions{UnreferencedOptions: UnreferencedOptions{From: 1, Below: 100, Apply: true}}
	if _, err := s.StartOnlineReclaim(ctx, opt); err != nil {
		t.Fatal(err)
	}
	zero := uint64(0)
	if _, err := s.SetOnlineReclaimRate(ctx, OnlineReclaimRateOptions{BytesPerSecond: &zero}); err != nil {
		t.Fatal(err)
	}
	st, err := s.OnlineReclaimStep(ctx, false)
	if err != nil || st.NextID != 100 || st.RangesDeleted != 1 || len(st.PendingLower) == 0 || st.DiskAfter == 0 {
		t.Fatalf("whole run: %+v %v", st, err)
	}
	// Model an in-flight Pebble flush. Cancel must retain the exact durable
	// obligation and cursor, and resume must reuse that flush rather than submit
	// another one. This also covers old checkpoints' pending compaction spans.
	flushed := make(chan struct{})
	s.onlineReclaim.flushed = flushed
	limited, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	got, err := s.OnlineReclaimStep(limited, false)
	if !errors.Is(err, context.DeadlineExceeded) || got.NextID != st.NextID || !bytes.Equal(got.PendingLower, st.PendingLower) || got.RangesDeleted != 1 {
		t.Fatalf("lost flush on cancel: %+v %v", got, err)
	}
	close(flushed)
	got, err = s.OnlineReclaimStep(ctx, true)
	if err != nil || len(got.PendingLower) != 0 || got.NextID != st.NextID || got.RangesDeleted != 1 {
		t.Fatalf("flush resume: %+v %v", got, err)
	}
	finishOnline(t, s)
}

func TestOnlineReclaimDebtPressure(t *testing.T) {
	var m pebble.Metrics
	m.Levels[6].Size = 100 << 30 // 5GiB of debt allowed on a 100GiB store.
	m.Compact.EstimatedDebt = 5<<30 - 1
	if onlineReclaimPressure(&m, 12) {
		t.Fatal("paused below debt limit")
	}
	m.Compact.EstimatedDebt++
	if !onlineReclaimPressure(&m, 12) {
		t.Fatal("ignored compaction debt")
	}
	m.Levels[6].Size = 10 << 40
	m.Compact.EstimatedDebt = 64 << 30
	if !onlineReclaimPressure(&m, 12) {
		t.Fatal("ignored 64GiB ceiling")
	}
	m.Levels[6].Size = 1 << 20
	m.Compact.EstimatedDebt = 1<<30 - 1
	if onlineReclaimPressure(&m, 12) {
		t.Fatal("ignored 1GiB floor")
	}
}
