package v2daemon

import (
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
)

// spec: A late sample above its series high water probes 0 writable sources and still checks the archived prefix.
func TestPerfPrometheusHighWaterProbe(t *testing.T) {
	reader := prompart.NewFloatReader(prompart.ReaderOptions{})
	defer reader.Close()
	name := string(prom.AppendValidatedName(nil, "one", "metric", nil))
	makeHead := func(value float64) prompart.FloatHead {
		t.Helper()
		head, _, err := prompart.PrepareFloatHead(map[string][]prom.WriteSeries{
			"one": {{Name: name, Data: []points.Point{{Timestamp: 2, Value: value}}}},
		})
		require(t, err)
		return head
	}
	archive, err := prompart.PublishFloatSeal(t.Context(), filepath.Join(t.TempDir(), "archive"), v2part.PartID{1}, 1, 1, makeHead(7), true)
	require(t, err)
	require(t, reader.InstallFloatArchive(archive, 0))
	// A sentinel in the writable source exposes an unnecessary probe: it
	// would collide with and take precedence over the archived point.
	reader.AppendFloatHead(makeHead(8))
	store := PrometheusStore{reader: reader}
	admission := promHeadAdmission{tenant: "one", minimum: 10, lateProbe: new(promLateProbe)}
	data := []points.Point{{Timestamp: 2, Value: 9}}
	probe := func(watermark int64) []prompart.FloatProbeHit {
		return store.probePrometheusLate(&admission, prom.WriteSeries{Name: name}, data, watermark, true, watermark, true)
	}
	if hits := probe(2); len(hits) != 1 || !hits[0].Present || hits[0].Value != 8 {
		t.Fatalf("control did not see the writable sentinel: %+v", hits)
	}
	if hits := probe(1); len(hits) != 1 || !hits[0].Present || hits[0].Value != 7 {
		t.Fatalf("high-water shortcut did not isolate the archive: %+v", hits)
	}
}

// spec: The fifth unordered timestamp lookup over 9 pending points builds 1 index and indexes only the appended suffix thereafter.
func TestPerfPrometheusPendingLateTimestampIndex(t *testing.T) {
	data := make([]points.Point, 9, 10)
	for index := range data {
		data[index].Timestamp = int64(100 - index)
	}
	var probe promTimestampProbe
	for range 4 {
		if !probe.contains(data, 94) || probe.set != nil {
			t.Fatal("indexed before four scans")
		}
	}
	if !probe.contains(data, 94) || probe.indexed != 9 || len(probe.set) != 9 {
		t.Fatalf("fifth probe did not index all nine points: %+v", probe)
	}
	delete(probe.set, 100)
	data = append(data, points.Point{Timestamp: 200})
	if !probe.contains(data, 200) || probe.contains(data, 100) || probe.indexed != 10 || probe.scans != 4 {
		t.Fatalf("the immutable prefix was scanned again: %+v", probe)
	}
}
