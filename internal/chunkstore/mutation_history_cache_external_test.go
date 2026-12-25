package chunkstore_test

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/whisperio"
)

const mutationHistoryTestEpoch = 1_000_000

func TestMutationHistoryCacheDifferential(t *testing.T) {
	for _, continuation := range []bool{false, true} {
		t.Run(fmt.Sprintf("continuation=%t", continuation), func(t *testing.T) {
			ctx := t.Context()
			var now atomic.Int64
			now.Store(mutationHistoryTestEpoch)
			var pause atomic.Pointer[proofRegistrationPause]
			ttl := 30 * time.Second
			options := store.Options{
				ExactBlocks: true, CacheSize: 1 << 20, MemTableSize: 1 << 20,
				SyncInterval: time.Hour, MutationProofScopeTTL: &ttl,
				Now: func() time.Time {
					if p := pause.Swap(nil); p != nil {
						close(p.locked)
						<-p.resume
					}
					return time.Unix(now.Load(), 0)
				},
			}
			if continuation {
				options.TimeBuckets = true
				options.Continuation = &whisperio.ContinuationCodec{ReuseBlockKeys: true, DirectLateWrites: true}
			}
			var dbs [2]*store.Store
			filesystems := [2]vfs.FS{vfs.NewMem(), vfs.NewMem()}
			open := func() {
				for i, fs := range filesystems {
					db, err := store.Open("/store", options.WithFS(fs))
					if err != nil {
						t.Fatal(err)
					}
					if i == 0 {
						db.DisableMutationHistoryCacheForTest()
					}
					dbs[i] = db
				}
			}
			closeStores := func() {
				for i, db := range dbs {
					if db != nil {
						if err := db.Close(); err != nil {
							t.Error(err)
						}
						dbs[i] = nil
					}
				}
			}
			defer closeStores()
			open()

			names := []string{"proof.normal", "proof.\xc2\xb5", "proof.\x80"}
			values := []float64{math.Float64frombits(0x7ff8000000000042), math.Inf(1), math.Inf(-1), math.Copysign(0, -1), 0.125, -17.5}
			for _, db := range dbs {
				for _, name := range names {
					_, err := db.Create(ctx, store.MetricConfig{
						Name: name, Retentions: []store.Retention{{Step: 1, Count: 512}, {Step: 4, Count: 256}},
						AggregationMethod: store.Average, XFilesFactor: 0.5,
					})
					if err != nil {
						t.Fatal(err)
					}
					var seed []store.Point
					for i, v := range values {
						seed = append(seed, store.Point{Timestamp: mutationHistoryTestEpoch - 90 + int64(i), Value: v})
					}
					if err := db.UpdateMany(ctx, name, seed); err != nil {
						t.Fatal(err)
					}
				}
			}
			compareMutationHistoryStores(t, dbs, names, -1)

			rng := rand.New(rand.NewSource(42))
			for i := range 64 {
				switch i {
				case 12, 45:
					for _, db := range dbs {
						_, reason, err := db.ContainedMutationProof(ctx, names[0], mutationHistoryTestEpoch-256, mutationHistoryTestEpoch-2)
						if err != nil || reason != "scope registered" {
							t.Fatalf("register: %q, %v", reason, err)
						}
					}
				case 20:
					for _, db := range dbs {
						registerProofDuringWrite(t, db, names[2], &pause)
					}
				case 36:
					for _, db := range dbs {
						if _, err := db.ResetMutationProofs(ctx); err != nil {
							t.Fatal(err)
						}
					}
				case 48:
					closeStores()
					open()
				case 56:
					now.Add(31) // Expire the registration that survived reopen.
				}
				name := names[rng.Intn(len(names))]
				if i == 56 {
					name = names[0]
				}
				points := []store.Point{
					{Timestamp: mutationHistoryTestEpoch - int64(rng.Intn(32)+3), Value: values[i%len(values)]},
					{Timestamp: mutationHistoryTestEpoch - int64(rng.Intn(850)+35), Value: rng.NormFloat64()},
					{Timestamp: mutationHistoryTestEpoch - int64(rng.Intn(200)+4), Value: rng.NormFloat64()},
				}
				points = append(points, store.Point{Timestamp: points[0].Timestamp, Value: rng.NormFloat64()})
				for _, db := range dbs {
					var err error
					if continuation && i%4 == 0 {
						err = db.UpdateBatch(ctx, []store.MetricUpdate{{Name: name, Points: points[:2]}, {Name: name, Points: points[2:]}}, nil)
					} else {
						err = db.UpdateMany(ctx, name, points)
					}
					if err != nil {
						t.Fatalf("step %d: %v", i, err)
					}
				}
				compareMutationHistoryStores(t, dbs, names, i)
			}
			for _, db := range dbs {
				stats := db.ProofStats()
				if stats.TrackedWrites == 0 || stats.UntrackedWrites == 0 || stats.ExpiredHistories == 0 {
					t.Fatalf("workload missed required proof paths: %+v", stats)
				}
			}
		})
	}
}

type proofRegistrationPause struct{ locked, resume chan struct{} }

// Hold registration at its clock read under the stripe, then start a write to
// the same warmed name. Compare both stores in the same commit order.
func registerProofDuringWrite(t *testing.T, db *store.Store, name string, pause *atomic.Pointer[proofRegistrationPause]) {
	t.Helper()
	ctx := t.Context()
	p := &proofRegistrationPause{locked: make(chan struct{}), resume: make(chan struct{})}
	pause.Store(p)
	registered := make(chan error, 1)
	go func() {
		_, _, err := db.MutationProof(ctx, name, mutationHistoryTestEpoch-256, mutationHistoryTestEpoch-1)
		registered <- err
	}()
	select {
	case <-p.locked:
	case err := <-registered:
		t.Fatalf("registration did not reach its write fence: %v", err)
	}
	tracked := db.ProofStats().TrackedWrites
	writing := make(chan struct{})
	written := make(chan error, 1)
	go func() {
		close(writing)
		written <- db.UpdateMany(ctx, name, []store.Point{{Timestamp: mutationHistoryTestEpoch - 17, Value: 12.5}})
	}()
	<-writing
	close(p.resume)
	for _, result := range []<-chan error{registered, written} {
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	}
	if got := db.ProofStats().TrackedWrites; got != tracked+1 {
		t.Fatalf("write missed concurrently registered history: tracked %d → %d", tracked, got)
	}
}

func compareMutationHistoryStores(t *testing.T, dbs [2]*store.Store, names []string, step int) {
	t.Helper()
	var keys [2][][2][]byte
	for i, db := range dbs {
		raw, err := db.RawKeyValuesForTest()
		if err != nil {
			t.Fatal(err)
		}
		for _, kv := range raw {
			key := kv[0]
			if bytes.HasPrefix(key, []byte("proof/ranges/")) || (len(key) == 17 && key[0] == 'r') {
				keys[i] = append(keys[i], kv)
			}
		}
	}
	if !slices.EqualFunc(keys[0], keys[1], func(a, b [2][]byte) bool {
		return bytes.Equal(a[0], b[0]) && bytes.Equal(a[1], b[1])
	}) {
		t.Fatalf("step %d: proof history or revision bytes differ", step)
	}
	for _, name := range names {
		want, err := dbs[0].Snapshot(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		got, err := dbs[1].Snapshot(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.EqualSnapshots(want, got); err != nil {
			t.Fatalf("step %d, %q: %v", step, name, err)
		}
		if want.Metadata.Name != name || len(want.Archives[0].Points) == 0 {
			t.Fatalf("step %d: empty or misnamed point fixture for %s", step, strings.ToValidUTF8(name, "?"))
		}
	}
}
