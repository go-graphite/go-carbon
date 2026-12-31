package cache

import (
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/points"
	"github.com/zeebo/xxh3"
)

func TestAdmissionObserverMatchesClassic(t *testing.T) {
	const name = "fixture.shadow"
	classic, mirrored := New(), New()
	var observed []points.Point
	mirrored.SetAdmissionObserver(func(metric string, data []points.Point) {
		if metric != name {
			t.Fatalf("observed name %q", metric)
		}
		observed = append(observed, data...)
	})
	for _, c := range []*Cache{classic, mirrored} {
		c.EnableInputLog()
		c.SetThrottle(func(p *points.Points, _ bool) bool { return p.Data[0].Value < 0 })
		c.Add(points.OnePoint(name, 1, 1))
		c.AddPoints([]byte(name), []points.Point{{Timestamp: 2, Value: 2}, {Timestamp: 3, Value: -3}})
		c.AddPointBatch([][]byte{[]byte(name)}, []points.Point{{Timestamp: 4, Value: 4}})
		slot := c.ResolveStreamName([]byte(name))
		c.AddStreamPoints([]byte(name), []points.Point{{Timestamp: 5, Value: 5}}, &slot)
		c.AddRecovered(points.OnePoint(name, 6, 6))
	}
	want := []points.Point{{Timestamp: 1, Value: 1}, {Timestamp: 2, Value: 2}, {Timestamp: 4, Value: 4}, {Timestamp: 5, Value: 5}}
	if !slices.Equal(observed, want) || !slices.Equal(classic.Get(name), mirrored.Get(name)) ||
		classic.AdmissionStats() != mirrored.AdmissionStats() {
		t.Fatalf("observer=%v classic=%v mirrored=%v", observed, classic.Get(name), mirrored.Get(name))
	}
	shard := int(xxh3.HashString(name) & (shardCount - 1))
	for _, c := range []*Cache{classic, mirrored} {
		got := c.TakeLogEntries(shard, 1, nil)
		if len(got) != len(want) {
			t.Fatalf("classic journal entries=%v", got)
		}
		for i, entry := range got {
			if entry.Metric() != name || entry.Timestamp != want[i].Timestamp || entry.Value != want[i].Value {
				t.Fatalf("classic journal entry %d: %+v", i, entry)
			}
		}
	}
}

func TestInternalStatsAdmissionSkipsShadow(t *testing.T) {
	const name = "fixture.stats"
	c := New()
	c.EnableInputLog()
	var observed []points.Point
	c.SetAdmissionObserver(func(_ string, data []points.Point) { observed = append(observed, data...) })
	c.AddInternal(points.OnePoint(name, 1, 1))
	c.Add(points.OnePoint(name, 2, 2))
	if len(observed) != 1 || observed[0].Timestamp != 2 || len(c.Get(name)) != 2 {
		t.Fatalf("observed = %v, cache = %v", observed, c.Get(name))
	}
	shard := int(xxh3.HashString(name) & (shardCount - 1))
	entries := c.TakeLogEntries(shard, 1, nil)
	if len(entries) != 2 || entries[0].Timestamp != 1 || entries[1].Timestamp != 2 {
		t.Fatalf("internal stats changed classic journal coverage: %v", entries)
	}
}
