package downsize

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
)

// scanFake serves bucket sums over fakeSync's points with buckyd's rules: the
// serving archive is the first covering From, a point counts when
// From <= ts < Until, NaN and Inf are skipped.
type scanFake struct {
	*proofFixture
	incapable map[string]bool
	callMu    sync.Mutex
	calls     map[string]int // store -> bucket scan requests
	drills    map[string]int // store -> per-name requests
	windowed  atomic.Int64   // names digested per name over the bulk window
}

// Digest counts only bulk-window digests: resolveAbsent's one-day target
// probe is outside the scan's scope and unchanged.
func (f *scanFake) Digest(ctx context.Context, store string, names []string, from, until int64) (map[string][]syncDigest, error) {
	if from == scanWindowFrom {
		f.windowed.Add(int64(len(names)))
	}
	return f.fakeSync.Digest(ctx, store, names, from, until)
}

func (f *scanFake) ScanCapable(_ context.Context, store string) (bool, error) {
	return !f.incapable[store], nil
}

func (f *scanFake) ScanDigest(_ context.Context, store string, r syncScanRequest) (syncScanReply, error) {
	f.callMu.Lock()
	if r.Buckets > 0 {
		f.calls[store]++
	} else {
		f.drills[store]++
	}
	f.callMu.Unlock()
	f.mu.Lock()
	defer f.mu.Unlock()
	reply := newScanReply(r.Buckets)
	reply.Calls = 1
	s := f.store(store)
	for _, n := range r.Names {
		schema, ok := s.archives[n]
		if !ok {
			continue
		}
		var step int64
		for _, a := range schema {
			if syncTestNow-a.Step*a.Points <= r.From {
				step = a.Step
				break
			}
		}
		var one, two chunkstore.PointSum
		h1, h2 := chunkstore.NameHash(r.Seed^uint64(step), n), chunkstore.NameHash2(r.Seed^uint64(step), n)
		for ts, v := range s.points[n][step] {
			if step > 0 && ts >= r.From && ts < r.Until {
				one.AddNamed(h1, ts, v)
				two.AddNamedAlt(h2, ts, v)
			}
		}
		sum := syncScanSum{N: 1, Sum: one.Sum, Sum2: two.Sum, Cnt: one.Count}
		if r.Buckets > 0 {
			reply.Buckets[chunkstore.NameHash(r.Seed, n)%uint64(r.Buckets)].add(sum)
		} else {
			reply.Names[n] = sum
		}
	}
	return reply, nil
}

const scanWindowFrom, scanWindowUntil = syncTestNow - 4*86400, syncTestNow - 7200

// scanFixture: count names on the target; with split, donor 1 holds the
// points before the window's midpoint and donor 2 the rest (disjoint).
func scanFixture(t *testing.T, count int, split bool) (*scanFake, syncOptions) {
	t.Helper()
	f := &scanFake{proofFixture: &proofFixture{fakeSync: newFakeSync(), epoch: "one", unknown: map[string]bool{}, seen: map[string]bool{}},
		incapable: map[string]bool{}, calls: map[string]int{}, drills: map[string]int{}}
	f.listPageSize = 1000
	schema := []syncArchive{{3600, 240}}
	for i := range count {
		n := fmt.Sprintf("metric.%04d", i)
		for _, host := range []string{syncT, syncD1, syncD2} {
			f.put(host, n, schema)
		}
		if split {
			mid := (scanWindowFrom + scanWindowUntil) / 2
			for ts := range f.store(syncT).points[n][3600] {
				if ts < mid {
					delete(f.store(syncD2).points[n][3600], ts)
				} else {
					delete(f.store(syncD1).points[n][3600], ts)
				}
			}
		}
	}
	o := syncOptions{rescanAll: true, to: syncT, from: []string{syncD1, syncD2}, state: t.TempDir(), batch: count, streams: 2, maxRounds: 1, noCopy: true,
		windows: syncRanges{{"bulk", scanWindowFrom, scanWindowUntil}}, now: func() time.Time { return time.Unix(syncTestNow, 0) }}
	return f, o
}

func scanRowsKind(t *testing.T, o syncOptions, kind string) []syncRow {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(o.state, "sync.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var rows []syncRow
	for _, line := range strings.Split(string(data), "\n") {
		var r syncRow
		if json.Unmarshal([]byte(line), &r) == nil && r.Kind == kind {
			rows = append(rows, r)
		}
	}
	return rows
}

func TestSyncScanUnionOfDisjointDonorsIsClean(t *testing.T) {
	t.Parallel()
	f, o := scanFixture(t, 40, true)
	if err := runSync(context.Background(), o, f); err != nil {
		t.Fatal(err)
	}
	if got := f.windowed.Load(); got != 0 {
		t.Fatalf("clean union still digested %d names per name", got)
	}
	for _, store := range []string{syncT, syncD1, syncD2} {
		if f.calls[store] != 1 || f.drills[store] != 0 {
			t.Fatalf("%s: %d scans %d drill-downs, want 1/0", store, f.calls[store], f.drills[store])
		}
	}
}

func TestSyncScanMatchesPerNameWindowVerdicts(t *testing.T) {
	t.Parallel()
	run := func(scan bool) (holes []syncHole, skipped []syncSkip, n int64) {
		f, o := scanFixture(t, 96, true)
		o.noScanDigest = !scan
		o.batch = 32
		delete(f.store(syncT).points["metric.0007"][3600], scanWindowFrom+3600)
		// The same finite points on a different serving step require
		// the ordinary schema verdict, even when timestamps match.
		const name = "metric.0055"
		donor := f.store(syncD1)
		donor.archives[name] = []syncArchive{{1800, 480}}
		donor.points[name][1800] = donor.points[name][3600]
		delete(donor.points[name], 3600)
		if err := runSync(context.Background(), o, f); !errors.Is(err, ErrSyncResidual) {
			t.Fatalf("scan=%t: want residual, got %v", scan, err)
		}
		for _, row := range scanRowsKind(t, o, "verified") {
			holes = append(holes, row.Holes...)
			skipped = append(skipped, row.Skipped...)
		}
		return holes, skipped, f.windowed.Load()
	}
	base, baseSkipped, baseReads := run(false)
	scan, scanSkipped, scanReads := run(true)
	if len(base) != 1 || base[0].Name != "metric.0007" || !slices.Equal(base, scan) ||
		len(baseSkipped) != 1 || baseSkipped[0].Name != "metric.0055" || !slices.Equal(baseSkipped, scanSkipped) {
		t.Fatalf("baseline %v/%v, scan %v/%v", base, baseSkipped, scan, scanSkipped)
	}
	if scanReads >= baseReads {
		t.Fatalf("per-name digest reads %d with scan, %d without", scanReads, baseReads)
	}
}

func TestSyncScanOverlappingDonorsNoFalseHole(t *testing.T) {
	t.Parallel()
	f, o := scanFixture(t, 20, false) // both donors hold every point
	if err := runSync(context.Background(), o, f); err != nil {
		t.Fatalf("overlap must verify through the point path, got %v", err)
	}
	if f.windowed.Load() == 0 {
		t.Fatal("overlapping donors cannot be clean by sum; want per-name digests")
	}
}

func TestSyncScanWritesAtWindowEdges(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		ts    int64
		dirty bool
	}{
		{"after until", scanWindowUntil + 3600, false},
		{"at until", scanWindowUntil - 1800, false},
		{"slot spanning until", scanWindowUntil - 3600, true},
		{"inside", scanWindowFrom + 7200, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f, o := scanFixture(t, 20, true)
			f.store(syncT).points["metric.0003"][3600][tc.ts] = 12345
			o.windows = syncRanges{{"bulk", scanWindowFrom, scanWindowUntil - 1800}}
			if err := runSync(context.Background(), o, f); err != nil {
				t.Fatal(err)
			}
			if dirty := f.windowed.Load() > 0; dirty != tc.dirty {
				t.Fatalf("dirty = %v (digests %d), want %v", dirty, f.windowed.Load(), tc.dirty)
			}
		})
	}
}

func TestSyncScanResumeRepeatsOnlyTheScan(t *testing.T) {
	t.Parallel()
	f, o := scanFixture(t, 30, true)
	delete(f.store(syncT).points["metric.0011"][3600], syncTestNow-3*86400)
	if err := runSync(context.Background(), o, f); !errors.Is(err, ErrSyncResidual) {
		t.Fatal(err)
	}
	before := f.windowed.Load()
	f.calls = map[string]int{}
	o.now = func() time.Time { return time.Unix(syncTestNow+600, 0) }
	if err := runSync(context.Background(), o, f); !errors.Is(err, ErrSyncResidual) {
		t.Fatal(err)
	}
	// Clean names reuse their frontier receipts. Only the open hole is
	// checked again by name (target + 2 donors), as on today's path.
	if got := f.windowed.Load() - before; got != 3 {
		t.Fatalf("resume digested %d names again, want 3 (the hole)", got)
	}
}

func TestSyncScanCallCountPerRound(t *testing.T) {
	t.Parallel()
	f, o := scanFixture(t, 200, true)
	o.batch = 50
	if err := runSync(context.Background(), o, f); err != nil {
		t.Fatal(err)
	}
	for _, store := range []string{syncT, syncD1, syncD2} {
		if f.calls[store] != 4 || f.drills[store] != 0 {
			t.Fatalf("%s: %d scans %d drill-downs, want 4/0", store, f.calls[store], f.drills[store])
		}
	}
	if f.windowed.Load() != 0 {
		t.Fatalf("digested %d by name", f.windowed.Load())
	}
}

func TestSyncScanFallsBackWhenAHolderLacksIt(t *testing.T) {
	t.Parallel()
	f, o := scanFixture(t, 20, true)
	f.incapable[syncD2] = true
	if err := runSync(context.Background(), o, f); err != nil {
		t.Fatal(err)
	}
	if len(f.calls) != 0 || f.windowed.Load() == 0 {
		t.Fatalf("scan calls %v digests %d: want today's path", f.calls, f.windowed.Load())
	}
}

func TestDecodeScanDigestContinuation(t *testing.T) {
	reply := newScanReply(2)
	next, err := decodeScanDigest([]byte(`{"B":0,"N":1,"Sum":"ff","Cnt":2}
{"B":1,"N":0,"Sum":"0000000000000000","Cnt":0}
{"End":true,"Names":1,"Next":"b","Truncated":true}
`), 2, &reply)
	if err != nil || next != "b" || reply.Buckets[0].Sum != 255 || reply.Buckets[0].Cnt != 2 {
		t.Fatalf("next %q err %v reply %+v", next, err, reply)
	}
	if _, err := decodeScanDigest([]byte(`{"B":0,"N":1,"Sum":"ff","Cnt":2}`+"\n"), 2, &reply); err == nil || !strings.Contains(err.Error(), "trailer") {
		t.Fatalf("missing trailer accepted: %v", err)
	}
	if _, err := decodeScanDigest([]byte(`{"End":true,"Error":"boom"}`), 2, &reply); err == nil {
		t.Fatal("error trailer accepted")
	}
	if _, err := parseVerifyUntil("2027-01-02T03:04:05Z"); err != nil {
		t.Fatal(err)
	}
	if v, _ := parseVerifyUntil("1800000000"); v != 1800000000 {
		t.Fatal(v)
	}
}

// Completed preview rounds must not be resumed, including via a cache that
// previously discarded scan rows or when the operator disables new scans.
func TestSyncScanRejectsPreviewReceipts(t *testing.T) {
	for _, cached := range []bool{false, true} {
		t.Run(fmt.Sprint(cached), func(t *testing.T) {
			j, s := checkpointFixture(t)
			if err := j.append(syncRow{Kind: "scan_verified", Round: 1, First: "a", Last: "b", Names: 2, ScanClean: 2}); err != nil {
				t.Fatal(err)
			}
			path := j.file.Name()
			identity, err := syncIdentity(s.o)
			if err != nil {
				t.Fatal(err)
			}
			if cached {
				s.startVerificationCheckpoint()
				if j.checkpoint == nil {
					t.Fatal("missing checkpoint")
				}
				// Reproduce the preview cache: no rule version, scan rows omitted.
				j.checkpoint.ScanSlotRule = ""
				kept := j.rows[:0]
				for _, r := range j.rows {
					if r.Kind != "scan_verified" {
						kept = append(kept, r)
					}
				}
				j.rows = kept
			}
			j.close()
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			reopened, err := openSyncJournal(path, identity)
			if err == nil {
				reopened.close()
				t.Fatal("preview scan receipt reused")
			}
			if !strings.Contains(err.Error(), "use a new --state") {
				t.Fatal(err)
			}
			after, err := os.ReadFile(path)
			if err != nil || string(after) != string(before) {
				t.Fatal("rejected resume changed journal", err)
			}
		})
	}
}

func TestSyncScanCheckpointRetainsSlotRule(t *testing.T) {
	for _, budget := range []int{syncCheckpointLimit / 2, 1} {
		t.Run(fmt.Sprint(budget), func(t *testing.T) {
			j, s := checkpointFixture(t)
			row := syncRow{Kind: "scan_verified", Round: 1, First: "a", Last: "b", Names: 2, ScanClean: 2, ScanSlotRule: syncScanSlotRule}
			if err := j.append(row); err != nil {
				t.Fatal(err)
			}
			s.startVerificationCheckpoint()
			if j.checkpoint == nil {
				t.Fatal("missing checkpoint")
			}
			if err := j.checkpointVerificationBudget(budget); err != nil {
				t.Fatal(err)
			}
			path, identity := j.file.Name(), j.checkpoint.Identity
			// Keep the requested inline/spilled checkpoint rather than close refreshing it.
			j.file.Close()
			j.lock.Close()
			resumed, err := openSyncJournal(path, identity)
			if err != nil {
				t.Fatal(err)
			}
			defer resumed.close()
			if resumed.checkpoint == nil || resumed.checkpoint.ScanSlotRule != syncScanSlotRule || len(resumed.rows) != 2 || resumed.rows[1].ScanSlotRule != syncScanSlotRule {
				t.Fatalf("scan receipt lost from checkpoint: %+v", resumed.rows)
			}
		})
	}
}

// READY can validate frontier metadata without opening the scan journal. Old
// window observations must not attest clean names through that alternate path.
func TestSyncScanLegacyFrontierCannotAttestReady(t *testing.T) {
	ctx := context.Background()
	f, o := scanFixture(t, 5, true)
	if err := runSync(ctx, o, f); err != nil {
		t.Fatal(err)
	}
	o.issues, _ = openSyncIssues(o.state)
	legacy := &syncFrontier{}
	if err := readReadyObservationJSON(filepath.Join(o.state, "verification-scope.json"), &legacy.scope); err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(legacy.scope)
	legacy.key = string(data) // the preview generation did not bind the slot rule
	var err error
	legacy.file, err = os.OpenFile(filepath.Join(o.state, "verification-frontier.bin"), os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.file.Close()
	s := &syncer{o: o, b: f, frontier: legacy}
	source := s.unionSource()
	defer source.close()
	for {
		name, _, err := source.next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		stamps, err := s.proofStamps(ctx, []string{name})
		if err != nil {
			t.Fatal(err)
		}
		record := legacy.record(name, stamps[0])
		if _, err := legacy.file.WriteAt(record[:], source.id()*32); err != nil {
			t.Fatal(err)
		}
	}
	known, changed, err := readyFrontierChanges(ctx, o, f)
	if err != nil || !known || len(changed) != 5 {
		t.Fatalf("legacy READY frontier known=%v changed=%v err=%v", known, changed, err)
	}
}
