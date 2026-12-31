package v2read

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func TestYoungTierQuotaPins(t *testing.T) {
	t.Setenv("CORE_MERGE_WORKERS", "0")
	old := v2part.IDKeys.Swap(true)
	t.Cleanup(func() { v2part.IDKeys.Store(old) })
	ctx := context.Background()
	reader, err := New(1, 16<<20, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	reader.Identities = &v2core.PolicyCatalog{}
	cfg := testConfig()
	cfg.L0, cfg.YoungPartBytes, cfg.SealInterval = true, 8<<10, time.Hour
	engine, err := v2core.Open(t.TempDir(), cfg, v2core.Hooks{
		IDKeys: true, Identities: reader.Identities, PublishPending: reader.PublishPending,
		Now: func() time.Time { return time.Unix(1, 0) },
	})
	if err != nil {
		reader.Close()
		t.Fatal(err)
	}
	defer func() {
		reader.Close()
		if err := engine.Close(); err != nil {
			t.Error(err)
		}
	}()
	makeBatch := func(name string, order uint64) v2core.Batch {
		t.Helper()
		policy, err := v2core.EncodeRollupPolicy(v2core.RollupPolicy{Name: v2part.ID(name), Group: "test",
			Config: sealrollup.Config{Method: sealrollup.Last, XFilesFactor: .5,
				Archives: []sealrollup.Archive{{Step: 1, Count: 200}, {Step: 10, Count: 200}}}})
		if err != nil {
			t.Fatal(err)
		}
		id := admittedID(t, engine, order, name, policy)
		return v2core.Batch{ID: id, Order: order, Clock: 1000, Policy: policy,
			Points: []v2core.Row{{ID: id, Time: 990, Bits: math.Float64bits(float64(order)), Seq: order}}}
	}
	if err := engine.AppendBatches(0, []v2core.Batch{makeBatch("young.pin", 1)}, 1, true); err != nil {
		t.Fatal(err)
	}
	g := reader.owners[0].Load()
	if g == nil || !g.retain() {
		t.Fatal("failed to hold young generation")
	}
	defer func() {
		if g != nil {
			g.release()
		}
	}()
	if !g.parts.HasYoungParts() {
		t.Fatal("first seal used the disk path")
	}
	held := engine.Observe().YoungPartBytes
	if held == 0 {
		t.Fatal("young generation has no byte charge")
	}
	const names = 1024
	batches := make([]v2core.Batch, 0, names)
	for i := range names {
		batches = append(batches, makeBatch(fmt.Sprintf("young.spill.%d", i), uint64(i+2)))
	}
	if err := engine.AppendBatches(0, batches, names+1, true); err != nil {
		t.Fatal(err)
	}
	if got := engine.DurableFrontier(0); got != names+1 {
		t.Fatalf("quota spill did not land durably: %d", got)
	}
	stats := engine.Observe()
	if stats.YoungPartBytes != held || stats.YoungPartBytesHighWater > cfg.YoungPartBytes {
		t.Fatalf("quota or reader pin accounting: held %d, live %d, peak %d", held, stats.YoungPartBytes, stats.YoungPartBytesHighWater)
	}
	view, err := g.forNames(ctx, []string{"young.pin"}, &stageCounters{})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := view.sealed.Records(ctx, "young.pin")
	if err != nil || len(rows) == 0 || rows[0].Sample.Bits != math.Float64bits(1) {
		t.Fatalf("retired generation changed: %+v, %v", rows, err)
	}
	g.release()
	g = nil
	if got := engine.Observe().YoungPartBytes; got != 0 {
		t.Fatalf("reader released its pin, live young bytes %d", got)
	}
}
