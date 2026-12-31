package whisperio

import (
	"bytes"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
)

func TestContinuationUpdateScratchDifferential(t *testing.T) {
	const base = 1_700_000_000
	ctx := t.Context()
	for _, buckets := range []bool{false, true} {
		t.Run(fmt.Sprintf("buckets=%v", buckets), func(t *testing.T) {
			now := int64(base)
			opts := store.Options{
				ExactBlocks: true, TimeBuckets: buckets, Continuation: &ContinuationCodec{},
				Now: func() time.Time { return time.Unix(now, 0) }, SyncInterval: time.Hour,
				CacheSize: 4 << 20, MemTableSize: 1 << 20, MetadataCacheSize: 8 << 20,
			}
			root := t.TempDir()
			seedDir := filepath.Join(root, "seed")
			seed, err := store.Open(seedDir, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if seed != nil {
					_ = seed.Close()
				}
			}()
			names := []string{"scratch.compressed", "scratch.classic", "scratch.referenced"}
			retentions := []store.Retention{{Step: 1, Count: 1024}, {Step: 8, Count: 384}, {Step: 40, Count: 256}}
			if _, err := seed.Create(ctx, store.MetricConfig{Name: names[0], Retentions: retentions, AggregationMethod: store.Sum, XFilesFactor: .5}); err != nil {
				t.Fatal(err)
			}
			history := make([][]store.Point, len(retentions))
			for ai, retention := range retentions {
				for ts := base - 600; ts < base; ts += retention.Step {
					history[ai] = append(history[ai], store.Point{Timestamp: int64(ts), Value: float64(ts % 31)})
				}
			}
			if err := seed.UpdateMany(ctx, names[0], history[0]); err != nil {
				t.Fatal(err)
			}
			for i, name := range names[1:] {
				kv, meta := mutationClassicFixture(t, i == 1, retentions, history, opts.Now)
				meta.Name = name
				image := classicTransfer(kv, store.Snapshot{Metadata: meta})
				if _, err := seed.ImportTransfer(ctx, []store.TransferMetric{image}); err != nil {
					t.Fatal(err)
				}
			}
			for _, name := range names {
				if proof, reason, err := seed.MutationProof(ctx, name, base-800, base+1000); err != nil || proof == "" {
					t.Fatalf("%s: seed proof %q (%s), %v", name, proof, reason, err)
				}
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
				opts.Continuation = &ContinuationCodec{keepUpdateAllocations: i == 0}
				db, err := store.Open(dir, opts)
				if err != nil {
					t.Fatal(err)
				}
				db.StopBackground()
				dbs[i] = db
				t.Cleanup(func() {
					if err := db.Close(); err != nil {
						t.Error(err)
					}
				})
			}
			rng := rand.New(rand.NewSource(20261228))
			bits := []uint64{0, 1 << 63, 1, 0x7ff8000000000042, math.Float64bits(1.25)}
			for round := range 12 {
				now += 36
				var updates []store.MetricUpdate
				for _, name := range names {
					n := 1 + rng.Intn(80)
					if round == 2 && name == names[0] {
						n = 1100 // use an input larger than the retained scratch
					}
					input := make([]store.Point, n)
					for i := range input {
						ts := now - 1 - int64(rng.Intn(36))
						if i%6 == 1 {
							ts -= int64(rng.Intn(250))
						}
						input[i] = store.Point{Timestamp: ts, Value: math.Float64frombits(bits[rng.Intn(len(bits))])}
					}
					updates = append(updates, store.MetricUpdate{Name: name, Points: input})
				}
				updates = append(updates, store.MetricUpdate{Name: names[round%len(names)], Points: []store.Point{{Timestamp: now - 1, Value: 7}}})
				for _, db := range dbs {
					if err := db.UpdateBatch(ctx, updates, nil); err != nil {
						t.Fatalf("round %d: %v", round, err)
					}
					if round == 5 {
						db.ForgetMetadataCacheForTest()
					}
				}
				for _, name := range names {
					a, ar, ae := dbs[0].MutationProof(ctx, name, base-800, base+1000)
					b, br, be := dbs[1].MutationProof(ctx, name, base-800, base+1000)
					if ae != nil || be != nil || a == "" || a != b || ar != br {
						t.Fatalf("round %d %s: proof %q (%s), %v vs %q (%s), %v", round, name, a, ar, ae, b, br, be)
					}
				}
				want, err := dbs[0].RawKeysForTest()
				if err != nil {
					t.Fatal(err)
				}
				got, err := dbs[1].RawKeysForTest()
				if err != nil {
					t.Fatal(err)
				}
				if len(want) != len(got) {
					t.Fatalf("round %d: raw key counts %d vs %d", round, len(want), len(got))
				}
				for i, entry := range want {
					// Pebble stores created from the same seed have different
					// process identities, but share the same proof lineage.
					if !bytes.Equal(entry.Key, got[i].Key) || (string(entry.Key) != "proof/identity" && !bytes.Equal(entry.Value, got[i].Value)) {
						t.Fatalf("round %d: raw entry mismatch at key %x", round, entry.Key)
					}
				}
			}
			for _, name := range names {
				for _, from := range []int{base - 200, base - 1500, base - 3500} {
					a, ae := dbs[0].Fetch(ctx, name, from, int(now))
					b, be := dbs[1].Fetch(ctx, name, from, int(now))
					if ae != nil || be != nil || a == nil || b == nil {
						t.Fatalf("%s from %d: fetch %v vs %v", name, from, ae, be)
					}
					if a.FromTime != b.FromTime || a.UntilTime != b.UntilTime || a.Step != b.Step ||
						!slices.EqualFunc(a.Values, b.Values, func(x, y float64) bool { return math.Float64bits(x) == math.Float64bits(y) }) {
						t.Fatalf("%s from %d: fetch values differ", name, from)
					}
				}
			}
		})
	}
}
