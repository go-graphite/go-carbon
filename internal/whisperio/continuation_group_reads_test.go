package whisperio

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
)

func TestClassicUpdateGroupReadDifferential(t *testing.T) {
	const metrics = 24
	const base = int64(1_000_000)
	ctx := t.Context()
	for _, buckets := range []bool{false, true} {
		t.Run(fmt.Sprintf("buckets=%v", buckets), func(t *testing.T) {
			now := base
			opts := store.Options{
				ExactBlocks: true, TimeBuckets: buckets, Continuation: &ContinuationCodec{keepClassicGroupGets: true},
				Now: func() time.Time { return time.Unix(now, 0) }, SyncInterval: time.Hour,
				CacheSize: 8 << 20, MemTableSize: 1 << 20, MetadataCacheSize: 16 << 20, BloomFilterBits: 10,
			}
			root := t.TempDir()
			seedDir := filepath.Join(root, "seed")
			seed, err := store.Open(seedDir, opts)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if seed != nil {
					_ = seed.Close()
				}
			})
			retentions := []store.Retention{{Step: 1, Count: 512}, {Step: 8, Count: 384}, {Step: 40, Count: 256}}
			history := make([][]store.Point, len(retentions))
			for ai, r := range retentions {
				step := int64(r.Step)
				end := base / step * step
				for ts := end - int64(r.Count-8)*step; ts < end; ts += step {
					history[ai] = append(history[ai], store.Point{Timestamp: ts, Value: float64(ts % 37)})
				}
			}
			classic, m := mutationClassicFixture(t, false, retentions, history, opts.Now)
			referenced, _ := mutationClassicFixture(t, true, retentions, history, opts.Now)
			mixed, mixedSnap := mixedClassicFixture(t)
			records := []store.TransferMetric{
				classicTransfer(classic, store.Snapshot{Metadata: m}),
				classicTransfer(referenced, store.Snapshot{Metadata: m}),
			}
			names := make([]string, metrics)
			for i := range names {
				names[i] = fmt.Sprintf("classic.group.%02d", i)
				record := records[i%len(records)]
				if i == 0 {
					record = classicTransfer(mixed, mixedSnap)
				}
				record.Config.Name, record.Version.Name = names[i], names[i]
				if _, err := seed.ImportTransfer(ctx, []store.TransferMetric{record}); err != nil {
					t.Fatal(err)
				}
				if _, _, err := seed.MutationProof(ctx, names[i], base-256, base+128); err != nil {
					t.Fatal(err)
				}
			}
			if err := seed.Flush(); err != nil {
				t.Fatal(err)
			}
			if err := seed.Close(); err != nil {
				t.Fatal(err)
			}
			seed = nil

			var dbs [2]*store.Store
			for i := range dbs {
				dir := filepath.Join(root, fmt.Sprint(i))
				if err := os.CopyFS(dir, os.DirFS(seedDir)); err != nil {
					t.Fatal(err)
				}
				opts.Continuation = &ContinuationCodec{keepClassicGroupGets: i == 0}
				db, err := store.Open(dir, opts)
				if err != nil {
					t.Fatal(err)
				}
				dbs[i] = db
				t.Cleanup(func() {
					if err := db.Close(); err != nil {
						t.Error(err)
					}
				})
				db.StopBackground()
			}
			var startupIdentity [2][]byte
			compareKeys := func() int {
				t.Helper()
				want, err := dbs[0].RawKeysForTest()
				if err != nil {
					t.Fatal(err)
				}
				got, err := dbs[1].RawKeysForTest()
				if err != nil {
					t.Fatal(err)
				}
				if len(want) != len(got) {
					t.Fatalf("at %d: raw key count %d vs %d", now, len(want), len(got))
				}
				for i := range want {
					if !bytes.Equal(want[i].Key, got[i].Key) {
						t.Fatalf("at %d: raw key %x differs from %x", now, want[i].Key, got[i].Key)
					}
					// Opening a store assigns its own process identity, even
					// with an identical proof era. Updates must preserve it.
					if string(want[i].Key) == "proof/identity" {
						if startupIdentity[0] == nil {
							startupIdentity = [2][]byte{want[i].Value, got[i].Value}
						}
						if !bytes.Equal(startupIdentity[0], want[i].Value) || !bytes.Equal(startupIdentity[1], got[i].Value) {
							t.Fatal("an update changed the process identity")
						}
					} else if !bytes.Equal(want[i].Value, got[i].Value) {
						t.Fatalf("at %d: raw value differs for key %x", now, want[i].Key)
					}
				}
				return len(got)
			}
			compareKeys()
			repair := []store.MetricUpdate{
				{Name: names[0], Points: []store.Point{{Timestamp: 999810, Value: 7}}},
				{Name: names[0], Points: []store.Point{{Timestamp: 999980, Value: 9}}},
			}
			for _, db := range dbs {
				before := ClassicReanchors()
				if err := db.UpdateBatch(ctx, repair, nil); err != nil {
					t.Fatal(err)
				}
				if ClassicReanchors().ReanchoredArchives-before.ReanchoredArchives != 1 {
					t.Fatal("expected one re-anchor")
				}
			}
			compareKeys()
			rng := rand.New(rand.NewSource(42))
			bits := []uint64{0, 1 << 63, 1, 0x7ff8000000000042, math.Float64bits(1.25)}
			for round := range 12 {
				now += 36
				for start := 1; start < len(names); start += 4 {
					var updates []store.MetricUpdate
					for i, name := range names[start:min(start+4, len(names))] {
						input := make([]store.Point, 0, 64)
						for j := range 12 + rng.Intn(35) {
							stamp := now - int64(rng.Intn(110))
							if j%7 == 0 {
								stamp -= int64(rng.Intn(2800))
							}
							input = append(input, store.Point{Timestamp: stamp, Value: math.Float64frombits(bits[rng.Intn(len(bits))])})
						}
						input = append(input, input[0], store.Point{Timestamp: input[0].Timestamp, Value: float64(round + i)})
						updates = append(updates, store.MetricUpdate{Name: name, Points: input})
					}
					if start%3 == 1 {
						updates = append(updates, updates[0]) // read the preceding staged write of this metric
					}
					for _, db := range dbs {
						if err := db.UpdateBatch(ctx, updates, nil); err != nil {
							t.Fatalf("round %d: %v", round, err)
						}
					}
				}
				for _, db := range dbs {
					if err := db.Flush(); err != nil {
						t.Fatal(err)
					}
					if round == 5 {
						db.ForgetMetadataCacheForTest()
					}
				}
				compareKeys()
			}
			for _, name := range names {
				want, err := dbs[0].Snapshot(ctx, name)
				if err != nil {
					t.Fatal(err)
				}
				got, err := dbs[1].Snapshot(ctx, name)
				if err != nil {
					t.Fatal(err)
				}
				if err := store.EqualSnapshots(want, got); err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				a, ar, ae := dbs[0].MutationProof(ctx, name, base-256, base+128)
				b, br, be := dbs[1].MutationProof(ctx, name, base-256, base+128)
				if ae != nil || be != nil || a != b || ar != br {
					t.Fatalf("%s: mutation proof differs: %q %q %v vs %q %q %v", name, a, ar, ae, b, br, be)
				}
			}
			t.Logf("%d keys and values match, %d metrics, 12 rounds, re-anchors on both paths", compareKeys(), len(names))
		})
	}
}
