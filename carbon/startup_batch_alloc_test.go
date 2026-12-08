package carbon

import (
	"fmt"
	"testing"
	"unsafe"

	"github.com/go-graphite/go-carbon/cache"
	"github.com/go-graphite/go-carbon/points"
)

func distinctRecords(n int) []points.Points {
	records := make([]points.Points, 0, n)
	for i := range n {
		p := points.OnePoint(fmt.Sprintf("dc1.service%04d.host%03d.requests.count", i/100, i%100), float64(i), 1700000000)
		records = append(records, *p)
	}
	return records
}

func TestReplayRecordsKeepOwnedNames(t *testing.T) {
	records := distinctRecords(8192)
	core := cache.New()
	core.SetMaxSize(0)
	sink := &startupSink{admission: core, add: core.AddRecoveredFrom, groupedAdd: core.AddRecoveryMetric}
	var batch captureBatch
	batch.prepareRecords(records, sink)
	if n := testing.AllocsPerRun(5, func() { batch.prepareRecords(records, sink) }); n > 16 {
		t.Fatalf("grouping %d owned records allocates %v times", len(records), n)
	}
	if batch.used != len(records) || batch.count != len(records) {
		t.Fatal(batch.used, batch.count)
	}
	for i := range batch.used {
		g := &batch.groups[i]
		if unsafe.StringData(g.name) != unsafe.StringData(records[i].Metric) || g.metric.OverheadBytes() != int64(len(g.name))+1024 {
			t.Fatalf("%s: owned name copied or mispriced", g.name)
		}
	}
}

// BenchmarkReplayPrepareRecords compares the former byte-copy grouping of
// decoded records with the owned-name path.
func BenchmarkReplayPrepareRecords(b *testing.B) {
	records := distinctRecords(65536)
	core := cache.New()
	core.SetMaxSize(0)
	for _, p := range records[:32768] {
		core.AddRecovered(points.OnePoint(p.Metric, 1, 1))
	}
	sink := &startupSink{admission: core, add: core.AddRecoveredFrom, groupedAdd: core.AddRecoveryMetric}
	for _, mode := range []string{"copy", "owned"} {
		b.Run(mode, func(b *testing.B) {
			var batch captureBatch
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if mode == "owned" {
					batch.prepareRecords(records, sink)
					continue
				}
				batch.reset()
				for _, p := range records {
					batch.add([]byte(p.Metric), p.Data, sink)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(records)), "ns/record")
		})
	}
}
