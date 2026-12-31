package ruler

import (
	"fmt"
	"math"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/value"

	"github.com/go-graphite/go-carbon/internal/promruler/rulelease"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

func TestOwnershipReloadReassignmentAndDeletion(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "owners")
	first, err := rulelease.OpenLocal(dir, testTenant, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	second, err := rulelease.OpenLocal(dir, testTenant, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Heartbeat(t.Context()); err != nil {
		t.Fatal(err)
	}
	peers, err := second.Heartbeat(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	key := rulestore.Key{Tenant: testTenant, Namespace: "rules"}
	for n := range 128 {
		key.Group = fmt.Sprint(n)
		object, err := key.ObjectKey()
		if err != nil {
			t.Fatal(err)
		}
		if peers.Prefers(object) {
			break
		}
		if n == 127 {
			t.Fatal("no group placed on second replica")
		}
	}
	if err := second.Leave(t.Context()); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var writes []uint64
	tick := time.Unix(1900000000, 0)
	query := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"scalar","result":[%d,"1"]}}`, tick.Unix())
	})
	write := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		data := parsedWrite(t, req)
		mu.Lock()
		defer mu.Unlock()
		for _, series := range data.Timeseries {
			for _, sample := range series.Samples {
				writes = append(writes, math.Float64bits(sample.Value))
			}
		}
		w.WriteHeader(http.StatusNoContent)
	})
	a := newTestEvaluatorWithOptions(t, query, write, func(o *Options) { o.Ownership = first })
	b := newTestEvaluatorWithOptions(t, query, write, func(o *Options) {
		o.Ownership, o.Store = second, a.opts.Store
	})
	assertMetric := func(e *Evaluator, metric string) {
		t.Helper()
		got := apiGet(e, "/metrics", "").Body.String()
		if !strings.Contains(got, metric) {
			t.Errorf("missing metric %q in %s", metric, got)
		}
	}
	group := rulestore.Group{Interval: 2 * time.Second, Rules: []rulestore.Rule{{Record: "result", Expr: "source"}}}
	put(t, a, key, group)
	refresh(t, a)
	old := find(t, a, key)
	a.evaluateTick(t.Context(), old, tick)
	a.evaluateTick(t.Context(), old, tick)
	assertMetric(a, `promruler_ownership_skipped_ticks_total{reason="duplicate"} 1`)

	group.Rules[0].Expr = "source * 1"
	put(t, a, key, group)
	refresh(t, a)
	reloaded := find(t, a, key)
	if reloaded == old || reloaded.lease != old.lease {
		t.Fatal("reload did not retain the ownership epoch")
	}
	assertMetric(a, `promruler_ownership_group_changes_total{reason="reloaded"} 1`)

	refresh(t, b)
	refresh(t, a)
	refresh(t, b)
	successor := find(t, b, key)
	if len(a.groups) != 0 || successor.lease.Epoch != old.lease.Epoch+1 {
		t.Fatalf("unexpected handoff: old process has %d groups, successor epoch %d", len(a.groups), successor.lease.Epoch)
	}
	assertMetric(a, `promruler_ownership_group_changes_total{reason="reassigned"} 1`)
	assertMetric(a, `promruler_ownership_group_changes_total{reason="deleted"} 0`)
	b.evaluateTick(t.Context(), successor, tick)
	b.evaluateTick(t.Context(), successor, tick.Add(group.Interval))
	mu.Lock()
	if len(writes) != 2 || writes[0] == value.StaleNaN || writes[1] == value.StaleNaN {
		t.Errorf("reassignment writes = %x", writes)
	}
	mu.Unlock()

	var reads atomic.Int64
	b.now = func() time.Time {
		return tick.Add(time.Duration(reads.Add(1)+1) * 2 * group.Interval)
	}
	if err := a.opts.Store.Delete(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	refresh(t, b)
	for _, w := range b.groups {
		if !w.retired || w.lease != successor.lease {
			t.Fatal("deletion did not keep its owner for the stale pass")
		}
		<-w.done
		b.evaluateRetirement(t.Context(), w, b.now())
	}
	refresh(t, b)
	refresh(t, a)
	assertMetric(b, `promruler_ownership_group_changes_total{reason="deleted"} 1`)
	mu.Lock()
	defer mu.Unlock()
	if len(writes) != 3 || writes[2] != value.StaleNaN {
		t.Fatalf("expected one deletion stale marker, writes = %x", writes)
	}
}
