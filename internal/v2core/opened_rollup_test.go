package v2core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

type partTableBuffer struct{ bytes.Buffer }

func (b *partTableBuffer) Write(p []byte) error { _, err := b.Buffer.Write(p); return err }
func (b *partTableBuffer) Finish() error        { return nil }
func (b *partTableBuffer) Abort()               {}

// A name lookup must open only the SST for its vshard, even when the
// publication holds many other parts.
func TestOpenedRollupTwentyThousandParts(t *testing.T) {
	t.Parallel()
	const backgroundParts = 20000
	root := t.TempDir()
	dir := filepath.Join(root, "parts")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	db, err := pebble.Open("manifest", &pebble.Options{FS: vfs.NewMem()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Set(rollupDirectoryKey, []byte(root), pebble.NoSync); err != nil {
		t.Fatal(err)
	}
	part := func(id uint64, name string, bits uint64) (v2part.Descriptor, string) {
		t.Helper()
		_, policy := rollupTestPolicy(t, name, "1s:1d", sealrollup.Last, .5)
		plan, err := newCoreRollups().plan(coreSealInput{Batches: []Batch{{ID: id, Policy: policy, Order: id, Clock: 1700000002, Points: []Row{{ID: id, Time: 1700000000, Bits: bits, Seq: id}}}}})
		if err != nil {
			t.Fatal(err)
		}
		defer plan.Abort()
		path := filepath.Join(root, name+".sst")
		d, err := WriteDenseRollupPart(path, plan.Files[0].encoded(), v2part.Provenance{Incarnation: v2part.PartID{1}, Stream: "test"})
		if err != nil {
			t.Fatal(err)
		}
		return d, path
	}
	const background = "opened.background"
	template, _ := part(1, background, 1<<63)
	firstKey, err := v2part.Decode(template.FirstKey)
	if err != nil {
		t.Fatal(err)
	}
	lastKey, err := v2part.Decode(template.LastKey)
	if err != nil {
		t.Fatal(err)
	}
	syntheticPart := func(number int) v2part.Descriptor {
		t.Helper()
		d, first, last := template, firstKey, lastKey
		d.Scope.Part = v2part.PartID{0xff}
		binary.BigEndian.PutUint64(d.Scope.Part[8:], uint64(number))
		first.Part, last.Part = d.Scope.Part, d.Scope.Part
		var err error
		d.FirstKey, err = v2part.Encode(first)
		if err != nil {
			t.Fatal(err)
		}
		d.LastKey, err = v2part.Encode(last)
		if err != nil {
			t.Fatal(err)
		}
		d.SHA256 = sha256.Sum256(d.FirstKey)
		return d
	}
	bind := func(w pebble.Writer, d v2part.Descriptor) {
		t.Helper()
		value, err := d.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Set(partBinding(sealedPartPrefix, d.SHA256), value, pebble.NoSync); err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()
	batch := db.NewBatch()
	defer batch.Close()
	// A cold vshard needs only valid bindings. An attempted open of any
	// background part will fail because only the target has an SST here.
	for i := range backgroundParts {
		bind(batch, syntheticPart(i))
	}
	name := "opened.target"
	for v2part.Route(v2part.ID(name)) == v2part.Route(background) {
		name += "x"
	}
	target, path := part(2, name, 0x7ff8000000000042)
	if err := os.Rename(path, filepath.Join(dir, hex.EncodeToString(target.SHA256[:])+".sst")); err != nil {
		t.Fatal(err)
	}
	bind(batch, target)
	if err := batch.Commit(pebble.NoSync); err != nil {
		t.Fatal(err)
	}
	inventory, err := loadRollupInventory(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	snap := db.NewSnapshot()
	defer func() { _ = snap.Close() }()
	blockCache := testBlockCache(t)
	parts, err := OpenRollupParts(context.Background(), snap, inventory, nil, blockCache, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { parts.Close() }()
	if len(parts.byIdentity) != backgroundParts+1 {
		t.Fatalf("opened inventory has %d bindings, want %d", len(parts.byIdentity), backgroundParts+1)
	}
	cache := NewRollupReadCache(1 << 20)
	var samples []time.Duration
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := range 200 {
		if i%20 == 0 {
			bind(db, syntheticPart(backgroundParts+i))
			inv, err := loadRollupInventory(t.Context(), db)
			if err != nil {
				t.Fatal(err)
			}
			inv.registry = inventory.registry
			nextSnap := db.NewSnapshot()
			next, err := OpenRollupParts(context.Background(), nextSnap, inv, nil, blockCache, 4<<20)
			if err != nil {
				t.Fatal(err)
			}
			for id, p := range parts.byIdentity {
				if next.byIdentity[id] != p {
					t.Fatal("reopened unchanged part")
				}
			}
			parts.Close()
			parts = next
			_ = snap.Close()
			snap = nextSnap
		}
		started := time.Now()
		view, err := parts.SnapshotForNames(context.Background(), snap, []string{name}, cache)
		if err != nil {
			t.Fatal(err)
		}
		records, err := view.Records(context.Background(), name)
		if err != nil || len(records) != 1 || records[0].Sample.Bits != 0x7ff8000000000042 {
			t.Fatalf("bit-exact render: %v %v", records, err)
		}
		samples = append(samples, time.Since(started))
	}
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	opened := 0
	for _, p := range parts.byIdentity {
		if p.opened {
			opened++
		}
	}
	if opened != 1 {
		t.Fatalf("opened %d files for one routed name", opened)
	}
	slices.Sort(samples)
	p99 := samples[len(samples)*99/100]
	if p99 > 50*time.Millisecond {
		t.Fatalf("p99 %s exceeds 50ms", p99)
	}
	t.Logf("parts=%d opened=%d render p99=%s heap before=%d after=%d fixture=%s", len(parts.byIdentity), opened, p99, before.HeapAlloc, after.HeapAlloc, time.Since(start))
	// Cancellation while another caller owns the part-open token must return
	// immediately; the next generation still owns exactly one reference.
	p := parts.routes[v2part.Route(v2part.ID(name))][0]
	<-p.gate
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = parts.SnapshotForNames(ctx, snap, []string{name}, cache)
	p.gate <- struct{}{}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation: %v", err)
	}
	parts.registry.mu.Lock()
	refs := p.refs
	parts.registry.mu.Unlock()
	if refs != 1 {
		t.Fatalf("references leaked: %d", refs)
	}
}

// testBlockCache is a per-test block cache; opened parts take their own references.
func testBlockCache(t testing.TB) *pebble.Cache {
	c := pebble.NewCacheWithShards(4<<20, 1)
	t.Cleanup(c.Unref)
	return c
}

// testRollupReader keeps immutable parts open between observations of one
// owner. Reset it before closing or reopening that owner.
type testRollupReader struct {
	cache  *pebble.Cache
	prior  *RollupSnapshot
	opened *OpenedRollupParts
}

func (r *testRollupReader) index(t *testing.T, pin *pebble.Snapshot, owner *coreOwner) *RollupSnapshot {
	t.Helper()
	ctx := context.Background()
	inv := gcInventory(owner)
	parts, err := OpenRollupParts(ctx, pin, inv, nil, r.cache, 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	r.opened.Close()
	r.opened = parts
	index, err := NewRollupSnapshot(WithOpenedRollupParts(ctx, parts), pin, r.prior, nil, inv, 0)
	if err != nil {
		t.Fatal(err)
	}
	r.prior = index
	return index
}

func (r *testRollupReader) reset() {
	r.opened.Close()
	r.opened, r.prior = nil, nil
}
