package cache

import (
	"testing"
	"unsafe"

	"github.com/go-graphite/go-carbon/points"
)

func TestResolveOwnedRecoveryMetricMatchesBorrowed(t *testing.T) {
	c := New()
	c.SetMaxSize(0)
	name := string([]byte("owned.metric.name"))
	m := c.ResolveRecoveryMetricString(name)
	b := c.ResolveRecoveryMetric([]byte(name))
	if m.Name() != b.Name() || m.OverheadBytes() != b.OverheadBytes() || m.hash != b.hash {
		t.Fatalf("owned %+v borrowed %+v", m, b)
	}
	if unsafe.StringData(m.Name()) != unsafe.StringData(name) {
		t.Fatal("new metric copied an owned name")
	}
	var stream RecoveryStream
	c.AddRecoveryMetric(m, points.OnePoint(m.Name(), 1, 2), stream.Next(), false)
	other := string([]byte(name))
	hit := c.ResolveRecoveryMetricString(other)
	if hit.OverheadBytes() != 0 || unsafe.StringData(hit.Name()) != unsafe.StringData(name) {
		t.Fatal("active metric must resolve to its item's spelling, uncharged")
	}
	if n := testing.AllocsPerRun(100, func() { c.ResolveRecoveryMetricString("absent.metric") }); n != 0 {
		t.Fatalf("owned resolve allocates %v", n)
	}
}
