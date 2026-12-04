package downsize

import (
	"context"
	"encoding/json"
	"math"
	"strings"
	"testing"
)

func TestSyncWindowCoarseSupplementaryDonor(t *testing.T) {
	t.Parallel()
	for _, digests := range []bool{false, true} {
		for _, primaryLast := range []bool{false, true} {
			for _, mode := range []string{"equal", "hole", "conflict", "no-match"} {
				t.Run(mode+map[bool]string{true: "/digest", false: "/fetch"}[digests]+map[bool]string{true: "/primary-last", false: "/primary-first"}[primaryLast], func(t *testing.T) {
					f := newFakeSync()
					o := convergeOptions(t)
					w := syncRange{"gap", syncTestNow - 7200, syncTestNow - 3600}
					fine := []syncArchive{{60, 10000}}
					coarse := []syncArchive{{1800, 10000}}
					f.put(syncT, "metric", fine)
					f.put(syncD1, "metric", fine)
					f.put(syncP, "metric", coarse)
					f.noDigest[syncT] = !digests
					if mode == "no-match" {
						o.from = []string{syncP}
					} else if primaryLast {
						o.from = []string{syncP, syncD1}
					}
					if mode == "hole" {
						delete(f.store(syncT).points["metric"][60], w.From)
					}
					if mode == "conflict" {
						f.store(syncT).points["metric"][60][w.From] = math.Copysign(0, -1)
					}
					s := &syncer{o: o, b: f}
					s.masks.Store("metric", uint64(3))
					row := syncRow{}
					if err := s.checkWindow(context.Background(), &row, []string{"metric"}, nil, w); err != nil {
						t.Fatal(err)
					}
					if mode == "no-match" {
						if len(row.Skipped) != 1 || row.Skipped[0].Reason != "schema_step_mismatch" {
							t.Fatalf("unmatched step accepted: %+v", row)
						}
						return
					}
					if len(row.Skipped) != 0 {
						t.Fatalf("compatible primary was rejected: %+v", row)
					}
					wantHoles := 0
					if mode == "hole" {
						wantHoles = 1
					}
					if len(row.Holes) != wantHoles {
						t.Fatalf("holes=%+v want=%d", row.Holes, wantHoles)
					}
					data, _ := json.Marshal(row)
					if !strings.Contains(string(data), `"reason":"coarser_donor_skipped"`) || !strings.Contains(string(data), `"source_step":1800`) || !strings.Contains(string(data), `"target_step":60`) {
						t.Fatalf("missing explicit coarse donor evidence: %s", data)
					}
					if mode == "conflict" && math.Float64bits(f.store(syncT).points["metric"][60][w.From]) != math.Float64bits(math.Copysign(0, -1)) {
						t.Fatal("target bits changed")
					}
				})
			}
		}
	}
}
