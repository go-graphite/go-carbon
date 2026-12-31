package downsize

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
)

// The replay fixture has 1,024,000 catalog ordinals, batch-sized bounds that
// move with the archive horizon, and one long-lived key with fragmented reads.
func BenchmarkReadyRedoScale(b *testing.B) {
	const names, batch, streams = 1_024_000, 500, 192
	for _, dirty := range []bool{false, true} {
		b.Run(fmt.Sprintf("dirty=%t", dirty), func(b *testing.B) {
			var rows []syncRow
			for first := int64(0); first < names; first += batch {
				var work []syncRedoWork
				for key := range 12 {
					work = append(work, syncRedoWork{
						Keys: []uint64{uint64(first)*12 + uint64(key)},
						IDs:  []syncRedoRange{{first, first + batch - 1}},
					})
				}
				var runs []syncRedoRange
				for off := int64(0); off < batch; off += 10 {
					runs = append(runs, syncRedoRange{first + off, first + off + 8})
				}
				work = append(work, syncRedoWork{Keys: []uint64{1 << 60}, IDs: runs})
				rows = append(rows, syncRow{Kind: "verified", Work: work})
			}
			b.ReportAllocs()
			b.ReportMetric(0, "ns/op")
			var measured int
			for wave := range b.N {
				b.StopTimer()
				g := newSyncRedoGuard(&syncJournal{rows: rows})
				var jobs [streams]struct {
					ctx context.Context
					row syncRow
				}
				for i := range jobs {
					first := ((wave*streams + i) % (names / batch)) * batch
					keys := make([]string, batch)
					ids := make([]int64, batch)
					for n := range keys {
						ids[n] = int64(first + n)
						keys[n] = strconv.Itoa(first + n)
						if dirty && n%10 == 0 {
							jobs[i].row.Holes = append(jobs[i].row.Holes, syncHole{Name: keys[n]})
						}
					}
					jobs[i].ctx = redoBatchContext(context.Background(), keys, ids)
					jobs[i].ctx.Value(syncRedoContextKey{}).(*syncRedoBatch).work = rows[first/batch].Work
				}
				b.StartTimer()
				var wg sync.WaitGroup
				for _, job := range jobs {
					wg.Go(func() { g.cleanWork(job.ctx, job.row) })
				}
				wg.Wait()
				measured += streams * batch
			}
			b.ReportMetric(float64(measured)/b.Elapsed().Seconds(), "names/s")
		})
	}
}
