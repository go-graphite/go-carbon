package cache

import (
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/points"
	"github.com/zeebo/xxh3"
)

// Keep the former synchronous rebuild as an independent cache-output oracle.
func synchronousItemRehash(m *itemMap) {
	if (m.used+1)*itemMapLoadDenominator <= len(m.slots)*itemMapLoadNumerator {
		return
	}
	n := len(m.slots)
	if (m.n+1)*itemMapLoadDenominator > n*itemMapLoadNumerator {
		n *= 2
	}
	if n == 0 {
		return
	}
	b := newItemTable(n)
	for _, slot := range m.slots {
		if slot.item != nil {
			slot.item.unbindStreamItem()
			b.setHashed(slot.item.hash, slot.item)
		}
	}
	*m = *b
}

// namesOnShard keeps the accepted names while reusing the hash input for
// candidates that map to other shards.
func namesOnShard(prefix string, count int, shard uint64) []string {
	names := make([]string, 0, count)
	buf := make([]byte, len(prefix), len(prefix)+20)
	copy(buf, prefix)
	for i := 0; len(names) < count; i++ {
		candidate := strconv.AppendInt(buf, int64(i), 10)
		if xxh3.Hash(candidate)&(shardCount-1) == shard {
			names = append(names, string(candidate))
		}
	}
	return names
}

// spec: An insert-only write-cache table avoids growth through 60% live occupancy and starts growing before live occupancy exceeds 75%.
func TestPerfItemMapLoadFactor(t *testing.T) {
	const slots = 1024
	table := newItemTable(slots)
	for index := range slots * 3 / 4 {
		if size := table.rehashSize(); size != 0 {
			if index < slots*3/5 {
				t.Fatalf("table starts growing with %d of %d slots occupied, want at least 60%%", index, slots)
			}
			if size <= slots {
				t.Fatalf("insert-only table requests %d slots without growing past %d", size, slots)
			}
			return
		}
		metric := fmt.Sprintf("load.%d", index)
		table.set(metric, newItem(metric, 0))
	}
	if size := table.rehashSize(); size <= slots {
		t.Fatalf("next insert at 75%% occupancy requests %d slots, want growth", size)
	}
}

func TestIncrementalRehashWriteoutOracle(t *testing.T) {
	t.Parallel()
	caches := [2]*Cache{New(), New()}
	for _, c := range caches {
		c.SetMaxSize(0)
		if err := c.SetWriteoutBatching(960, 960*time.Second); err != nil {
			t.Fatal(err)
		}
		if err := c.SetWriteoutSpread(.25); err != nil {
			t.Fatal(err)
		}
		c.SetWriteoutPacing(true)
		c.SetWriteoutSparseSpread(true)
	}
	// Real names concentrated on one shard force multi-step growth and tombstone
	// compaction in an ordinary unit test, including updates behind the cursor.
	names := namesOnShard("rehash.oracle.", 1800, 0)
	rng := rand.New(rand.NewPCG(123, 456))
	bits := []uint64{0, 1 << 63, 0x7ff0000000000000, 0xfff0000000000000, 0x7ff8000000000012, 0x3ff0000000000001}
	for round := range 5 {
		for i, name := range names {
			value := math.Float64frombits(bits[rng.IntN(len(bits))])
			ts := int64(10000 + round*17 - i%29)
			for k, c := range caches {
				sh := c.GetShard(name)
				if k == 0 {
					synchronousItemRehash(&sh.items)
				}
				series := c.ResolveStreamName([]byte(name)).(*StreamSeries)
				c.addStreamSeries(series, value, ts)
			}
		}
		// Queue membership and persisted point bits must match while
		// growth is unfinished, after replacements and after tombstone compaction.
		now := time.Now().Add(time.Hour)
		plans := [2]map[string][]points.Point{}
		for k, c := range caches {
			plans[k] = make(map[string][]points.Point)
			q, _ := c.makeQueueAt(now)
			for len(q) > 0 {
				name := <-q
				// Drain alternating names so the following round also reuses tombstones.
				if round < 4 && len(name)%2 == round%2 {
					continue
				}
				p, ok := c.PopNotConfirmed(name)
				if !ok {
					t.Fatalf("missing queue name %s", name)
				}
				plans[k][name] = p.Data
				c.Confirm(p)
			}
		}
		if len(plans[0]) != len(plans[1]) {
			t.Fatalf("round %d: different queue lengths", round)
		}
		for name, want := range plans[0] {
			got := plans[1][name]
			if len(got) != len(want) {
				t.Fatalf("%s: point count %d want %d", name, len(got), len(want))
			}
			for i, p := range want {
				if got[i].Timestamp != p.Timestamp || math.Float64bits(got[i].Value) != math.Float64bits(p.Value) {
					t.Fatalf("%s point %d: bits or timestamp changed", name, i)
				}
			}
		}
	}
	for _, c := range caches {
		if c.Size() != 0 || c.NotConfirmedLength() != 0 {
			t.Fatal("undrained cache")
		}
	}
}

// spec: A write-cache insert that starts incremental rehashing scans at most 64 old slots before releasing the shard for other work.
func TestPerfItemRehashBoundsAndMutations(t *testing.T) {
	const slots = 4096
	m := newItemTable(slots)
	count := 0
	for ; count < slots && m.rehashSize() == 0; count++ {
		name := fmt.Sprintf("bounded.%d", count)
		m.set(name, newItem(name, 0))
	}
	if count == slots {
		t.Fatal("table reached capacity without starting growth")
	}
	original := &m.slots[0]
	m.set("trigger", newItem("trigger", 0))
	if m.rebuilding == nil || m.rehashCursor <= 0 || m.rehashCursor > 64 || &m.slots[0] != original {
		t.Fatalf("first rehash step scanned %d slots, want 1–64 without replacing the active table", m.rehashCursor)
	}
	// Mutations to copied and uncopied slots must both reach the replacement.
	want := map[string]*item{}
	for name, it := range m.all {
		want[name] = it
	}
	for i := range count {
		name := fmt.Sprintf("bounded.%d", i)
		if i%3 == 0 {
			m.remove(name)
			delete(want, name)
		} else if i%3 == 1 {
			it := newItem(name, 0)
			m.set(name, it)
			want[name] = it
		}
	}
	for m.rebuilding != nil {
		m.rehashStep()
	}
	for name, it := range want {
		if m.get(name) != it {
			t.Fatalf("lost/replaced %s", name)
		}
	}
	if m.len() != len(want) {
		t.Fatalf("count=%d want=%d", m.len(), len(want))
	}
}

// The full-size single-shard probe complements the 10x catalog-scaled burst.
// Seed tombstones as a steady draining cache has: the hourly population can
// cross the used-slot threshold even when live names still fit the table.
func TestHourlyFullShardRehash(t *testing.T) {
	if os.Getenv("HOURLY_BURST") != "1" {
		t.Skip("set HOURLY_BURST=1")
	}
	for _, legacy := range []bool{true, false} {
		sh := &Shard{items: *newItemTable(65536)}
		for i := range 40960 {
			name := fmt.Sprintf("full-shard.%08d", i)
			sh.items.set(name, newItem(name, 0))
		}
		for i := range 16960 {
			sh.items.remove(fmt.Sprintf("full-shard.%08d", i))
		}
		var peak time.Duration
		start := time.Now()
		for i := range 16000 {
			name := fmt.Sprintf("full-shard.new.%08d", i)
			it := newItem(name, 0)
			hash := xxh3.HashString(name)
			if legacy {
				sh.mu.Lock()
			} else {
				sh.lockForInsert(hash, name)
			}
			held := time.Now()
			if legacy {
				synchronousItemRehash(&sh.items)
			}
			sh.items.setHashed(hash, it)
			peak = max(peak, time.Since(held))
			sh.mu.Unlock()
		}
		if sh.items.len() != 40000 || sh.items.rebuilding != nil {
			t.Fatal("wrong final population or unfinished rebuild")
		}
		t.Logf("legacy=%t existing=24000 new=16000 slots=%d max-hold=%s elapsed=%s", legacy, len(sh.items.slots), peak, time.Since(start))
	}
}

// spec: A rejected insert into a 4,096-slot table charges the extra prepared rehash storage before accepting any points.
func TestPerfPreparedRehashAccountsRejectedAdmission(t *testing.T) {
	c := New()
	sh := c.data[0]
	sh.items = *newItemTable(4096)
	for i := range 2560 {
		name := fmt.Sprintf("rejected.seed.%d", i)
		sh.items.set(name, newItem(name, 0))
	}
	c.SetMaxBytes(1) // Every new point is refused; prepared storage still belongs here.
	before := c.EstimatedBytes()
	var name string
	for i := 0; ; i++ {
		name = fmt.Sprintf("rejected.new.%d", i)
		if c.GetShard(name) == sh {
			break
		}
	}
	c.AddPoint([]byte(name), 1, 1)
	if sh.items.rebuilding == nil || sh.items.get(name) != nil {
		t.Fatal("expected prepared table and rejected point")
	}
	if got := c.EstimatedBytes(); got <= before {
		t.Fatalf("prepared table not charged: %d <= %d", got, before)
	}
}
