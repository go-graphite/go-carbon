package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

func TestOpenRejectsLegacyOrInvalidMarkerWithoutModification(t *testing.T) {
	for _, marker := range []string{"", "go-carbon-chunks-v3\n", "go-carbon-chunks"} {
		t.Run(marker, func(t *testing.T) {
			fs := vfs.NewMem()
			const dir = "/store"
			if err := fs.MkdirAll(dir, 0755); err != nil {
				t.Fatal(err)
			}
			if marker == "" {
				f, err := fs.Create(fs.PathJoin(dir, "MANIFEST-legacy"))
				if err != nil {
					t.Fatal(err)
				}
				if err := f.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				f, err := fs.Create(fs.PathJoin(dir, "CHUNKSTORE"))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.Write([]byte(marker)); err != nil {
					t.Fatal(err)
				}
				if err := f.Close(); err != nil {
					t.Fatal(err)
				}
			}
			before, err := fs.List(dir)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := Open(dir, Options{fs: fs}); !errors.Is(err, ErrFormat) {
				t.Fatalf("Open error = %v, want ErrFormat", err)
			}
			after, err := fs.List(dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(before) != len(after) {
				t.Fatalf("Open modified rejected directory: before=%v after=%v", before, after)
			}
			for i := range before {
				if before[i] != after[i] {
					t.Fatalf("Open modified rejected directory: before=%v after=%v", before, after)
				}
			}
		})
	}
}

func TestOpenUpgradesV1MarkerAfterOpeningDatabase(t *testing.T) {
	fs := vfs.NewMem()
	const dir = "/store"
	if err := fs.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	f, err := fs.Create(fs.PathJoin(dir, "CHUNKSTORE"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte(formatMarkerV1)); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	s, err := Open(dir, Options{fs: fs})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestStore(t, s)
	f, err = fs.Open(fs.PathJoin(dir, "CHUNKSTORE"))
	if err != nil {
		t.Fatal(err)
	}
	data, readErr := io.ReadAll(f)
	if err := errors.Join(readErr, f.Close()); err != nil {
		t.Fatal(err)
	}
	if string(data) != formatMarkerV2 {
		t.Fatalf("marker = %q, want %q", data, formatMarkerV2)
	}
}

func TestEpochClockDoesNotEncodeUnknownActivity(t *testing.T) {
	t.Parallel()
	s, err := Open(t.TempDir(), Options{Now: func() time.Time { return time.Unix(0, 0) }})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestStore(t, s)
	m := createTestMetric(t, s, "epoch")
	got, err := s.Metadata(context.Background(), m.Name)
	if err != nil {
		t.Fatal(err)
	}
	if got.LastUpdate.IsZero() {
		t.Fatal("epoch activity decoded as unknown")
	}
}

func TestActivityTracksSuccessfulMutationsOnly(t *testing.T) {
	t.Parallel()
	now := time.Unix(100_000, 0)
	s, err := Open(t.TempDir(), Options{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestStore(t, s)
	m := createTestMetric(t, s, "activity")
	if !m.LastUpdate.Equal(now) {
		t.Fatalf("created activity = %v, want %v", m.LastUpdate, now)
	}
	now = now.Add(time.Minute)
	assertActivityIgnoresNoOpMutations(t, s, m, now)
	now = now.Add(time.Minute)
	if err := s.UpdateManyForArchive(context.Background(), m.Name, []Point{{Timestamp: 99_900, Value: 1}}, 60*256); err != nil {
		t.Fatal(err)
	}
	assertSuccessfulActivityUpdate(t, s, m, now)
	now = now.Add(-2 * time.Hour)
	if err := s.UpdateManyForArchive(context.Background(), m.Name, []Point{{Timestamp: 99_840, Value: 2}}, 60*256); err != nil {
		t.Fatal(err)
	}
	assertBackwardClockDoesNotMoveActivity(t, s, m.Name)
}

func assertActivityIgnoresNoOpMutations(t *testing.T, s *Store, m Metadata, now time.Time) {
	t.Helper()
	if err := s.UpdateMany(context.Background(), m.Name, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateMany(context.Background(), m.Name, []Point{{Timestamp: 1, Value: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateManyForArchive(context.Background(), m.Name,
		[]Point{{Timestamp: 99_900, Value: 99}, {Timestamp: -1, Value: 1}}, 60*256); err == nil {
		t.Fatal("invalid point accepted after a valid point in the same batch")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := s.UpdateMany(ctx, m.Name, []Point{{Timestamp: now.Unix(), Value: 1}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled update error = %v", err)
	}
	got, err := s.Metadata(context.Background(), m.Name)
	if err != nil {
		t.Fatal(err)
	}
	if got.Revision != m.Revision || !got.LastUpdate.Equal(m.LastUpdate) {
		t.Fatalf("no-op update changed metadata: %+v", got)
	}
}

func assertSuccessfulActivityUpdate(t *testing.T, s *Store, m Metadata, now time.Time) {
	t.Helper()
	got, err := s.Metadata(context.Background(), m.Name)
	if err != nil {
		t.Fatal(err)
	}
	if got.Revision != m.Revision+1 || !got.LastUpdate.Equal(now) {
		t.Fatalf("successful update metadata = %+v, want revision %d activity %v", got, m.Revision+1, now)
	}
}

func assertBackwardClockDoesNotMoveActivity(t *testing.T, s *Store, name string) {
	t.Helper()
	got, err := s.Metadata(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	if !got.LastUpdate.Equal(time.Unix(100_120, 0)) {
		t.Fatalf("backward clock moved activity backward: %v", got.LastUpdate)
	}
}

func TestInitializeActivityUpgradesLegacyRevisionOnce(t *testing.T) {
	t.Parallel()
	now := time.Unix(100_000, 0)
	s, err := Open(t.TempDir(), Options{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestStore(t, s)
	m := createTestMetric(t, s, "legacy-activity")
	if err := s.db.Set(revisionKey(m), uint64Bytes(m.Revision), pebble.Sync); err != nil {
		t.Fatal(err)
	}
	legacy, err := s.Metadata(context.Background(), m.Name)
	if err != nil {
		t.Fatal(err)
	}
	if !legacy.LastUpdate.IsZero() {
		t.Fatalf("legacy activity = %v, want unknown", legacy.LastUpdate)
	}
	now = now.Add(time.Minute)
	if err := s.InitializeActivity(context.Background(), m.Name, legacy); err != nil {
		t.Fatal(err)
	}
	initialized, err := s.Metadata(context.Background(), m.Name)
	if err != nil {
		t.Fatal(err)
	}
	if initialized.Revision != legacy.Revision+1 || !initialized.LastUpdate.Equal(now) {
		t.Fatalf("initialized metadata = %+v", initialized)
	}
	if err := s.InitializeActivity(context.Background(), m.Name, legacy); !errors.Is(err, ErrConflict) {
		t.Fatalf("repeated initialization = %v, want ErrConflict", err)
	}
}

func TestAdministrativeMutationsUseLocalActivityTime(t *testing.T) {
	t.Parallel()
	now := time.Unix(100_000, 0)
	s, err := Open(t.TempDir(), Options{Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestStore(t, s)
	config := MetricConfig{Name: "activity-admin", Retentions: []Retention{{Step: 60, Count: 256}}, AggregationMethod: Average}
	snapshot := Snapshot{Metadata: Metadata{MetricConfig: config}, Archives: []Archive{{Retention: config.Retentions[0], Points: []Point{{Timestamp: 99_900, Value: 1}}}}}
	snapshot.Metadata.LastUpdate = now.Add(24 * time.Hour)
	imported, err := s.CreateFromSnapshot(context.Background(), snapshot)
	if err != nil || !imported.LastUpdate.Equal(now) {
		t.Fatalf("import = %+v, %v", imported, err)
	}
	now = now.Add(time.Minute)
	replaced, err := s.Replace(context.Background(), snapshot)
	if err != nil || !replaced.LastUpdate.Equal(now) {
		t.Fatalf("replace = %+v, %v", replaced, err)
	}
	now = now.Add(time.Minute)
	snapshot.Archives[0].Points = append(snapshot.Archives[0].Points, Point{Timestamp: 99_960, Value: 2})
	filled, err := s.Fill(context.Background(), snapshot)
	if err != nil || !filled.LastUpdate.Equal(now) {
		t.Fatalf("fill = %+v, %v", filled, err)
	}
}

func TestActivityRevisionIsAtomicWithDataAcrossRecovery(t *testing.T) {
	for _, tt := range []struct {
		name     string
		interval time.Duration
		sync     bool
		wantData bool
	}{
		{name: "synchronous", wantData: true},
		{name: "unsynced", interval: time.Hour},
		{name: "periodically synced", interval: time.Hour, sync: true, wantData: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			testActivityRevisionRecovery(t, tt.interval, tt.sync, tt.wantData)
		})
	}
}

func testActivityRevisionRecovery(t *testing.T, interval time.Duration, sync, wantData bool) {
	t.Helper()
	strict := vfs.NewStrictMem()
	now := time.Unix(100_000, 0)
	s, err := Open("/store", Options{fs: strict, SyncInterval: interval, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	m := createTestMetric(t, s, "activity-recovery")
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	writeActivityRecoveryMutation(t, s, m.Name, sync)
	closeForCrashRecovery(t, s, strict)
	assertActivityRecovery(t, strict, m, now, wantData)
}

func writeActivityRecoveryMutation(t *testing.T, s *Store, name string, sync bool) {
	t.Helper()
	if err := s.UpdateManyForArchive(context.Background(), name, []Point{{Timestamp: 99_900, Value: 1}}, 60*256); err != nil {
		t.Fatal(err)
	}
	if sync {
		if err := s.db.LogData(nil, pebble.Sync); err != nil {
			t.Fatal(err)
		}
	}
}

func closeForCrashRecovery(t *testing.T, s *Store, strict *vfs.MemFS) {
	t.Helper()
	strict.SetIgnoreSyncs(true)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	strict.ResetToSyncedState()
	strict.SetIgnoreSyncs(false)
}

func assertActivityRecovery(t *testing.T, strict *vfs.MemFS, m Metadata, now time.Time, wantData bool) {
	t.Helper()
	reopened, err := Open("/store", Options{fs: strict, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestStore(t, reopened)
	got, err := reopened.Snapshot(context.Background(), m.Name)
	if err != nil {
		t.Fatal(err)
	}
	if wantData {
		if got.Metadata.Revision != m.Revision+1 || !got.Metadata.LastUpdate.Equal(now) || len(got.Archives[0].Points) != 1 {
			t.Fatalf("recovered updated state = %+v", got)
		}
	} else if got.Metadata.Revision != m.Revision || !got.Metadata.LastUpdate.Equal(m.LastUpdate) || len(got.Archives[0].Points) != 0 {
		t.Fatalf("recovered partial mutation = %+v", got)
	}
}

func TestOpenLockFailureDoesNotUpgradeV1Marker(t *testing.T) {
	fs := vfs.NewMem()
	const dir = "/store"
	if err := fs.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	f, err := fs.Create(fs.PathJoin(dir, "CHUNKSTORE"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte(formatMarkerV1)); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	locked, err := pebble.Open(dir, &pebble.Options{FS: fs, Merger: chunkMerger})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = locked.Close() }()
	if _, err := Open(dir, Options{fs: fs}); err == nil {
		t.Fatal("opened store despite held Pebble lock")
	}
	f, err = fs.Open(fs.PathJoin(dir, "CHUNKSTORE"))
	if err != nil {
		t.Fatal(err)
	}
	data, readErr := io.ReadAll(f)
	if err := errors.Join(readErr, f.Close()); err != nil {
		t.Fatal(err)
	}
	if string(data) != formatMarkerV1 {
		t.Fatalf("lock failure upgraded marker to %q", data)
	}
}

func TestCreateMetadataUpdateAndExactFloatBits(t *testing.T) {
	t.Parallel()
	s, now := openTestStore(t, t.TempDir(), Options{})
	defer closeTestStore(t, s)
	m := createTestMetric(t, s, "bits")
	if m.Revision != 1 || m.ID == 0 || m.Generation != 1 {
		t.Fatalf("unexpected created metadata: %#v", m)
	}
	got, err := s.Metadata(context.Background(), "bits")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, m) {
		t.Fatalf("metadata mismatch: got %#v want %#v", got, m)
	}

	negativeZero := math.Float64frombits(1 << 63)
	payloadNaN := math.Float64frombits(0x7ff8000000000042)
	points := []Point{{Timestamp: int64(now - 120), Value: negativeZero}, {Timestamp: int64(now - 60), Value: payloadNaN}}
	if err := s.UpdateManyForArchive(context.Background(), "bits", points, 60*256); err != nil {
		t.Fatal(err)
	}
	series, err := s.Fetch(context.Background(), "bits", now-180, now)
	if err != nil {
		t.Fatal(err)
	}
	if series.Metadata.Revision != 2 {
		t.Fatalf("fetch observed revision %d, want 2", series.Metadata.Revision)
	}
	if len(series.Values) != 3 {
		t.Fatalf("values = %v", series.Values)
	}
	if math.Float64bits(series.Values[0]) != math.Float64bits(negativeZero) || math.Float64bits(series.Values[1]) != math.Float64bits(payloadNaN) {
		t.Fatalf("float bits changed: %x %x", math.Float64bits(series.Values[0]), math.Float64bits(series.Values[1]))
	}
}

func TestRejectsRetentionBeyondTransferFormat(t *testing.T) {
	t.Parallel()
	if strconv.IntSize < 64 {
		t.Skip("the invalid fields do not fit in int")
	}
	s, _ := openTestStore(t, t.TempDir(), Options{})
	defer closeTestStore(t, s)
	tooLarge := uint64(math.MaxUint32) + 1
	for _, retention := range []Retention{{Step: 1, Count: int(tooLarge)}, {Step: int(tooLarge), Count: 1}, {Step: 2, Count: int(tooLarge / 2)}} {
		_, err := s.Create(context.Background(), MetricConfig{
			Name: "invalid-retention", Retentions: []Retention{retention}, AggregationMethod: Average,
		})
		if err == nil {
			t.Fatalf("created unrepresentable retention: %+v", retention)
		}
	}
}

func TestRejectsTimestampOverflowOn32Bit(t *testing.T) {
	if strconv.IntSize != 32 {
		t.Skip("timestamp fits in int on this architecture")
	}
	s, _ := openTestStore(t, t.TempDir(), Options{})
	defer closeTestStore(t, s)
	m := createTestMetric(t, s, "overflow")
	ctx := context.Background()
	points := []Point{{Timestamp: int64(math.MaxInt32) + 1, Value: 9}}
	if err := s.UpdateMany(ctx, m.Name, points); err == nil {
		t.Fatal("normal update accepted an overflowing timestamp")
	}
	if err := s.UpdateManyForArchive(ctx, m.Name, points, 60*256); err == nil {
		t.Fatal("direct update accepted an overflowing timestamp")
	}
	got, err := s.Metadata(ctx, m.Name)
	if err != nil || got.Revision != m.Revision {
		t.Fatalf("rejected update changed revision: %+v, %v", got, err)
	}
	s.now = func() time.Time { return time.Unix(int64(math.MaxInt32)+1, 0) }
	if err := s.UpdateMany(ctx, m.Name, nil); err == nil {
		t.Fatal("update accepted an overflowing clock")
	}
	if _, err := s.Fetch(ctx, m.Name, 0, 1); err == nil {
		t.Fatal("fetch accepted an overflowing clock")
	}
}

func TestRejectsNegativeDirectArchiveAndSnapshotTimestamps(t *testing.T) {
	t.Parallel()
	s, _ := openTestStore(t, t.TempDir(), Options{})
	defer closeTestStore(t, s)
	m := createTestMetric(t, s, "negative-direct")
	if err := s.UpdateManyForArchive(context.Background(), m.Name, []Point{{Timestamp: -1, Value: 1}}, 60*256); err == nil {
		t.Fatal("direct update accepted negative timestamp")
	}
	snapshot, err := s.Snapshot(context.Background(), m.Name)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Archives[0].Points) != 0 {
		t.Fatalf("negative timestamp wrote physical points: %#v", snapshot.Archives[0].Points)
	}

	config := MetricConfig{Name: "negative-snapshot", Retentions: []Retention{{Step: 60, Count: 256}}, AggregationMethod: Average}
	_, err = s.CreateFromSnapshot(context.Background(), Snapshot{Metadata: Metadata{MetricConfig: config}, Archives: []Archive{{Retention: config.Retentions[0], Points: []Point{{Timestamp: -1, Value: 1}}}}})
	if err == nil {
		t.Fatal("snapshot accepted negative timestamp")
	}
	if _, err := s.Metadata(context.Background(), config.Name); !errors.Is(err, ErrNotFound) {
		t.Fatalf("rejected snapshot published metric: %v", err)
	}
}

func TestNormalUpdateDropsExpiredNegativeTimestamp(t *testing.T) {
	t.Parallel()
	s, _ := openTestStore(t, t.TempDir(), Options{})
	defer closeTestStore(t, s)
	m := createTestMetric(t, s, "expired-negative")
	if err := s.UpdateMany(context.Background(), m.Name, []Point{{Timestamp: -1, Value: 1}}); err != nil {
		t.Fatalf("expired negative update = %v, want classic-compatible drop", err)
	}
	snapshot, err := s.Snapshot(context.Background(), m.Name)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Archives[0].Points) != 0 {
		t.Fatalf("expired negative timestamp wrote physical points: %#v", snapshot.Archives[0].Points)
	}
}

func TestWriteMaterializationAtFourSurvivesCompactionAndReopen(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, now := openTestStore(t, dir, Options{})
	m := createTestMetric(t, s, "materialize")
	if deltasBeforeSet >= materializeAt {
		t.Fatalf("write threshold %d must remain below codec limit %d", deltasBeforeSet, materializeAt)
	}
	// The initial Set and three full merge chains exercise the shorter write
	// bound without changing the independently validated 32-operand format.
	const chains = 3
	updates := 1 + deltasBeforeSet*chains
	writeMaterializedChains(t, s, m, "materialize", now, updates)
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	m, err := s.Metadata(context.Background(), "materialize")
	if err != nil {
		t.Fatal(err)
	}
	v, closer, err := s.db.Get(chunkKey(m, 0, ((now-60)/60)%256/chunkSlots))
	if err != nil {
		t.Fatal(err)
	}
	var c chunk
	err = decodeChunk(v, &c)
	closer.Close()
	if err != nil {
		t.Fatal(err)
	}
	if c.Deltas != 0 {
		t.Fatalf("Deltas = %d, want materialized 0", c.Deltas)
	}
	if got, want := s.Stats().Materializations, uint64(1+chains); got != want {
		t.Fatalf("materializations = %d, want %d", got, want)
	}
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	closeTestStore(t, s)
	s, _ = openTestStore(t, dir, Options{})
	defer closeTestStore(t, s)
	series, err := s.Fetch(context.Background(), "materialize", now-120, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(series.Values) != 2 || series.Values[0] != float64(updates-1) || !math.IsNaN(series.Values[1]) {
		t.Fatalf("reopened values = %v", series.Values)
	}
}

func writeMaterializedChains(t *testing.T, s *Store, m Metadata, name string, now, updates int) {
	t.Helper()
	for i := 0; i < updates; i++ {
		if err := s.UpdateManyForArchive(context.Background(), name, []Point{{Timestamp: int64(now - 60), Value: float64(i)}}, 60*256); err != nil {
			t.Fatalf("update %d: %v", i, err)
		}
		if deltas := storedChunkDeltas(t, s, m, now-60); deltas >= deltasBeforeSet {
			t.Fatalf("update %d left %d merge operands, bound is %d", i, deltas, deltasBeforeSet)
		}
	}
}

const (
	syncFailureChild = "GO_CARBON_CHUNKSTORE_SYNC_FAILURE_CHILD"
	syncFailureDir   = "GO_CARBON_CHUNKSTORE_SYNC_FAILURE_DIR"
)

func TestSyncFailureIsFailStopAndPreservesAcknowledgedWrite(t *testing.T) {
	t.Parallel()
	if os.Getenv(syncFailureChild) == "1" {
		runSyncFailureChild(t, os.Getenv(syncFailureDir))
		return
	}

	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestSyncFailureIsFailStopAndPreservesAcknowledgedWrite$")
	cmd.Env = append(os.Environ(), syncFailureChild+"=1", syncFailureDir+"="+dir)
	output, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("child unexpectedly survived a WAL Sync failure: %s", output)
	}
	if !strings.Contains(string(output), "pebble: fatal commit error: injected sync failure") {
		t.Fatalf("child did not fail from Pebble's fatal commit path: %s", output)
	}
	if strings.Contains(string(output), "WAL Sync failure returned instead of failing the process") {
		t.Fatalf("child reached the post-update fallback: %s", output)
	}

	// Pebble v1.1.5 treats a WAL commit failure as fatal. That fail-stop
	// behavior occurs before go-carbon can acknowledge the update; reopening
	// must retain every write that had already completed a successful Sync.
	s, now := openTestStore(t, dir, Options{})
	defer closeTestStore(t, s)
	series, err := s.Fetch(context.Background(), "recovery", now-180, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(series.Values) < 1 || series.Values[0] != 1 {
		t.Fatalf("recovered values = %v, want acknowledged value", series.Values)
	}
}

func runSyncFailureChild(t *testing.T, dir string) {
	t.Helper()
	if dir == "" {
		t.Fatal("missing child store directory")
	}
	fs := &syncFailFS{FS: vfs.Default}
	s, now := openTestStore(t, dir, Options{fs: fs})
	createTestMetric(t, s, "recovery")
	if err := s.UpdateManyForArchive(context.Background(), "recovery", []Point{{Timestamp: int64(now - 120), Value: 1}}, 60*256); err != nil {
		t.Fatal(err)
	}
	fs.fail.Store(true)
	// The default Pebble logger terminates the process here. Reaching this line
	// would silently acknowledge a write after its requested Sync failed.
	_ = s.UpdateManyForArchive(context.Background(), "recovery", []Point{{Timestamp: int64(now - 60), Value: 2}}, 60*256)
	t.Fatal("WAL Sync failure returned instead of failing the process")
}

func TestStrictMemCrashPreservesSyncedMaterialization(t *testing.T) {
	strict := vfs.NewStrictMem()
	const dir = "/new-parent/store"
	s, now := openTestStore(t, dir, Options{fs: strict})
	m := createTestMetric(t, s, "strict-recovery")
	const strictChains = 3
	strictUpdates := 1 + deltasBeforeSet*strictChains
	writeMaterializedChains(t, s, m, "strict-recovery", now, strictUpdates)
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}

	// Treat this write as unacknowledged. StrictMem discards it during the
	// simulated crash; code must not rely on its presence after recovery.
	strict.SetIgnoreSyncs(true)
	if err := s.UpdateManyForArchive(context.Background(), "strict-recovery", []Point{{Timestamp: int64(now), Value: 99}}, 60*256); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	strict.ResetToSyncedState()
	strict.SetIgnoreSyncs(false)
	s, _ = openTestStore(t, dir, Options{fs: strict})
	defer closeTestStore(t, s)

	m, err := s.Metadata(context.Background(), "strict-recovery")
	if err != nil {
		t.Fatal(err)
	}
	v, closer, err := s.db.Get(chunkKey(m, 0, ((now-60)/60)%256/chunkSlots))
	if err != nil {
		t.Fatal(err)
	}
	var c chunk
	err = decodeChunk(v, &c)
	closer.Close()
	if err != nil {
		t.Fatal(err)
	}
	if c.Deltas != 0 {
		t.Fatalf("Deltas after strict recovery = %d, want materialized 0", c.Deltas)
	}
	series, err := s.Fetch(context.Background(), "strict-recovery", now-120, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(series.Values) != 2 || series.Values[0] != float64(strictUpdates-1) {
		t.Fatalf("recovered values = %v, want synced materialized value", series.Values)
	}
	if !math.IsNaN(series.Values[1]) && series.Values[1] != 99 {
		t.Fatalf("unacknowledged value = %v, want missing or 99", series.Values[1])
	}
}

func storedChunkDeltas(t *testing.T, s *Store, m Metadata, timestamp int) uint32 {
	t.Helper()
	r := m.Retentions[0]
	slot := (timestamp / r.Step) % r.Count
	v, closer, err := s.db.Get(chunkKey(m, 0, slot/chunkSlots))
	if err != nil {
		t.Fatal(err)
	}
	defer closer.Close()
	var c chunk
	if err := decodeChunk(v, &c); err != nil {
		t.Fatal(err)
	}
	return c.Deltas
}

func TestConcurrentUpdatesHaveConsistentFetchMetadata(t *testing.T) {
	t.Parallel()
	s, now := openTestStore(t, t.TempDir(), Options{})
	defer closeTestStore(t, s)
	createTestMetric(t, s, "concurrent")
	const writers = 16
	var wg sync.WaitGroup
	errCh := make(chan error, writers)
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errCh <- s.UpdateManyForArchive(context.Background(), "concurrent", []Point{{Timestamp: int64(now - (i+1)*60), Value: float64(i)}}, 60*256)
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
	series, err := s.Fetch(context.Background(), "concurrent", now-(writers+1)*60, now)
	if err != nil {
		t.Fatal(err)
	}
	if series.Metadata.Revision != writers+1 {
		t.Fatalf("revision = %d, want %d", series.Metadata.Revision, writers+1)
	}
	for i, value := range series.Values[:writers] {
		if value != float64(writers-1-i) {
			t.Fatalf("values[%d] = %v, want %d", i, value, writers-1-i)
		}
	}
	if !math.IsNaN(series.Values[writers]) {
		t.Fatalf("values[%d] = %v, want NaN", writers, series.Values[writers])
	}
}

func openTestStore(t *testing.T, dir string, opts Options) (*Store, int) {
	t.Helper()
	// Local fixtures need only a tiny reserve; production defaults to 200 GiB.
	if opts.RelayoutMinFreeBytes == 0 {
		opts.RelayoutMinFreeBytes = 1
	}
	if opts.MemTableSize == 0 {
		opts.MemTableSize = 1 << 20
	}
	if opts.fs == nil {
		opts.fs = noSyncFS{FS: vfs.Default}
	}
	const now = 100_000
	if opts.Now == nil {
		opts.Now = func() time.Time { return time.Unix(now, 0) }
	}
	s, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	return s, now
}

func closeTestStore(t *testing.T, s *Store) {
	t.Helper()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func createTestMetric(t *testing.T, s *Store, name string) Metadata {
	t.Helper()
	m, err := s.Create(context.Background(), MetricConfig{
		Name:              name,
		Retentions:        []Retention{{Step: 60, Count: 256}},
		AggregationMethod: Average,
	})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

type syncFailFS struct {
	vfs.FS
	fail atomic.Bool
}

func (fs *syncFailFS) Create(name string) (vfs.File, error) {
	f, err := fs.FS.Create(name)
	return fs.wrap(f), err
}
func (fs *syncFailFS) Open(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	f, err := fs.FS.Open(name, opts...)
	return fs.wrap(f), err
}
func (fs *syncFailFS) OpenReadWrite(name string, opts ...vfs.OpenOption) (vfs.File, error) {
	f, err := fs.FS.OpenReadWrite(name, opts...)
	return fs.wrap(f), err
}
func (fs *syncFailFS) OpenDir(name string) (vfs.File, error) {
	f, err := fs.FS.OpenDir(name)
	return fs.wrap(f), err
}
func (fs *syncFailFS) ReuseForWrite(oldname, newname string) (vfs.File, error) {
	f, err := fs.FS.ReuseForWrite(oldname, newname)
	return fs.wrap(f), err
}
func (fs *syncFailFS) wrap(f vfs.File) vfs.File {
	if f == nil {
		return nil
	}
	return syncFailFile{File: f, fail: &fs.fail}
}

type syncFailFile struct {
	vfs.File
	fail *atomic.Bool
}

func (f syncFailFile) Sync() error {
	if f.fail.Load() {
		return errors.New("injected sync failure")
	}
	return f.File.Sync()
}

func (f syncFailFile) SyncData() error {
	if f.fail.Load() {
		return errors.New("injected sync failure")
	}
	return f.File.SyncData()
}

func (f syncFailFile) SyncTo(length int64) (bool, error) {
	if f.fail.Load() {
		return false, errors.New("injected sync failure")
	}
	return f.File.SyncTo(length)
}

func TestTargetFileSizeOption(t *testing.T) {
	t.Parallel()
	if _, err := Open(t.TempDir(), Options{TargetFileSize: -1}); err == nil {
		t.Fatal("accepted a negative target file size")
	}
	if _, err := Open(t.TempDir(), Options{BytesPerSync: -1}); err == nil {
		t.Fatal("accepted negative bytes per sync")
	}
	s, _ := openTestStore(t, t.TempDir(), Options{ExactBlocks: true, TargetFileSize: 64 << 20, BytesPerSync: 32 << 20})
	defer closeTestStore(t, s)
	if s.pebbleOptions.BytesPerSync != 32<<20 {
		t.Fatalf("bytes per sync %d", s.pebbleOptions.BytesPerSync)
	}
	for level := 0; level < numLevels; level++ {
		if got := s.pebbleOptions.Level(level).TargetFileSize; got != 64<<20 {
			t.Fatalf("level %d target %d", level, got)
		}
	}
}

func TestFetchSnapshotsReleasedBeforeClose(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dir := t.TempDir()
	s, now := openTestStore(t, dir, Options{ExactBlocks: true})
	m, err := s.Create(ctx, MetricConfig{Name: "released", Retentions: []Retention{{Step: 1, Count: 600}}, AggregationMethod: Average, XFilesFactor: .5})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateMany(ctx, m.Name, []Point{{Timestamp: int64(now - 5), Value: 3}}); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 500 {
				if series, err := s.Fetch(ctx, m.Name, now-10, now); err != nil || series == nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	// Pebble refuses to close with unreleased snapshots.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s, _ = openTestStore(t, dir, Options{ExactBlocks: true})
	closeTestStore(t, s)
}

func TestWALSyncCoalescesConcurrentRequests(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const dir = "/store"
	fs := vfs.NewMem()
	s, _ := openTestStore(t, dir, Options{fs: fs, ExactBlocks: true, SyncInterval: time.Hour})
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 20 {
				if _, err := s.Create(ctx, MetricConfig{Name: fmt.Sprintf("sync.%d.%d", i, j), Retentions: []Retention{{Step: 1, Count: 60}}, AggregationMethod: Average, XFilesFactor: .5}); err != nil {
					t.Error(err)
					return
				}
				if err := s.syncWAL(); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.syncWAL(); err == nil {
		t.Fatal("sync accepted after close")
	}
	s, _ = openTestStore(t, dir, Options{fs: fs, ExactBlocks: true})
	defer closeTestStore(t, s)
	if _, err := s.Metadata(ctx, "sync.63.19"); err != nil {
		t.Fatalf("synced metric lost across reopen: %v", err)
	}
}
