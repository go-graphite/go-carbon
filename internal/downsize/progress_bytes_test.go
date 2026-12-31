package downsize

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func near(got, want float64) bool { return math.Abs(got-want) <= 1e-6*math.Max(1, math.Abs(want)) }

func TestByteProgressCountsPhaseBytesAndRate(t *testing.T) {
	b := newByteProgress("")
	now := time.Unix(1000, 0)
	p := progressSnapshot{Phase: "copy", Done: 0, Total: 1000}
	b.fillAt(now, &p)
	if p.BytesDone != 0 || p.BytesPerSecond != 0 || p.BytesLeftEstimate != -1 {
		t.Fatalf("before any batch: %+v", p)
	}
	b.observeAt(now.Add(30*time.Second), "donor", 100, 100*4096)
	b.observeAt(now.Add(60*time.Second), "donor", 100, 100*4096)
	p = progressSnapshot{Phase: "copy", Done: 200, Total: 1000}
	b.fillAt(now.Add(60*time.Second), &p)
	if p.BytesDone != 200*4096 {
		t.Fatal(p.BytesDone)
	}
	if !near(p.BytesPerSecond, 200*4096/60.0) {
		t.Fatal(p.BytesPerSecond)
	}
	if !near(p.BytesPerName, 4096) || !near(p.BytesPerNameBySource["donor"], 4096) {
		t.Fatal(p.BytesPerName, p.BytesPerNameBySource)
	}
	if p.BytesLeftEstimate != 800*4096 {
		t.Fatal(p.BytesLeftEstimate)
	}
	// The rate window is three minutes; an idle copy loses its old rate.
	p = progressSnapshot{Phase: "copy", Done: 200, Total: 1000}
	b.fillAt(now.Add(5*time.Minute), &p)
	if p.BytesPerSecond != 0 || p.BytesDone != 200*4096 {
		t.Fatal("idle", p.BytesPerSecond, p.BytesDone)
	}
	// A new phase or round restarts the count, like done/total.
	b.begin()
	p = progressSnapshot{Phase: "fill", Round: 1, Done: 0, Total: 10}
	b.fillAt(now.Add(6*time.Minute), &p)
	if p.BytesDone != 0 || p.BytesLeftEstimate != 10*4096 {
		t.Fatal("fill round 1", p.BytesDone, p.BytesLeftEstimate)
	}
	// Batches committed after a begin count for the new phase even before
	// its first snapshot.
	b.observeAt(now.Add(7*time.Minute), "donor", 5, 5*4096)
	p = progressSnapshot{Phase: "fill", Round: 1, Done: 5, Total: 10}
	b.fillAt(now.Add(7*time.Minute), &p)
	if p.BytesDone != 5*4096 {
		t.Fatal("fill round 1 bytes", p.BytesDone)
	}
	b.begin()
	p = progressSnapshot{Phase: "fill", Round: 2, Done: 0, Total: 10}
	b.fillAt(now.Add(7*time.Minute), &p)
	if p.BytesDone != 0 {
		t.Fatal("round change kept bytes", p.BytesDone)
	}
	// Phases that copy nothing get no estimate, so a percent panel shows a gap.
	for _, phase := range []string{"verify round 2", "discover", "ready", "discover-copy"} {
		p = progressSnapshot{Phase: phase, Round: 2, Done: 1, Total: 10}
		b.fillAt(now.Add(8*time.Minute), &p)
		if p.BytesLeftEstimate != -1 {
			t.Fatal(phase, p.BytesLeftEstimate)
		}
	}
	// A store wait keeps the copy phase's estimate.
	p = progressSnapshot{Phase: "copy", Done: 200, Total: 1000, WaitingForStore: true}
	b.fillAt(now.Add(8*time.Minute), &p)
	if p.BytesLeftEstimate != 800*4096 {
		t.Fatal("waiting", p.BytesLeftEstimate)
	}
}

// Donors differ 25x in bytes/name. The estimate follows the donor that is
// copying now, not the lifetime average dominated by the first donor.
func TestByteProgressEstimateFollowsActiveDonor(t *testing.T) {
	const small, large = 5800.0, 146000.0
	b := newByteProgress("")
	now := time.Unix(0, 0)
	for i := range 100 {
		b.observeAt(now.Add(time.Duration(i)*time.Second), "small", 2800, int64(2800*small))
	}
	now = now.Add(100 * time.Second)
	b.mu.Lock()
	if got := b.perName(now); !near(got, small) {
		t.Fatal("first donor", got)
	}
	b.mu.Unlock()
	// Both donors active: a recent-names weighted mix of their own ratios.
	b.observeAt(now, "large", 110, int64(110*large))
	b.mu.Lock()
	got := b.perName(now)
	b.mu.Unlock()
	if got <= small || got >= large {
		t.Fatal("mix", got)
	}
	// The first donor finished two minutes ago; only the second one counts.
	for i := range 60 {
		b.observeAt(now.Add(time.Duration(i)*5*time.Second), "large", 110, int64(110*large))
	}
	later := now.Add(5 * time.Minute)
	p := progressSnapshot{Phase: "copy", Done: 85_100_000, Total: 98_660_000}
	b.fillAt(later, &p)
	if !near(p.BytesPerName, large) || !near(p.BytesPerNameBySource["small"], small) {
		t.Fatal(p.BytesPerName, p.BytesPerNameBySource)
	}
	if want := int64(13_560_000 * large); p.BytesLeftEstimate != want {
		t.Fatal(p.BytesLeftEstimate, want)
	}
	// With every donor idle, the latest donor's ratio still answers.
	p = progressSnapshot{Phase: "copy", Done: 1, Total: 2}
	b.fillAt(later.Add(time.Hour), &p)
	if !near(p.BytesPerName, large) {
		t.Fatal("idle", p.BytesPerName)
	}
}

// One odd batch must not swing a donor's ratio; a few GiB of batches do.
func TestByteProgressDonorRatioWindow(t *testing.T) {
	b := newByteProgress("")
	now := time.Unix(0, 0)
	for range 200 {
		b.observeAt(now, "d", 1000, 1000*10_000) // 10 MB batches at 10 KB/name
	}
	b.observeAt(now, "d", 1, 16<<20) // one 16 MiB name
	d := b.donors["d"]
	if got := d.perName(); got > 11_000 {
		t.Fatal("one batch swung the ratio", got)
	}
	for range 600 {
		b.observeAt(now, "d", 100, 100*100_000)
	}
	if got := d.perName(); got < 90_000 {
		t.Fatal("did not follow the donor", got)
	}
}

func TestByteProgressResumeCarriesOver(t *testing.T) {
	dir := unsyncedStateDir(t)
	path := filepath.Join(dir, "progress.json")
	saved := progressSnapshot{Phase: "copy", Done: 85_100_000, Total: 98_660_000, BytesDone: 1_278_000_000_000, BytesPerName: 146_000, Status: "interrupted"}
	if err := atomicStateJSON(path, saved); err != nil {
		t.Fatal(err)
	}
	b := newByteProgress(path)
	now := time.Unix(1000, 0)
	// A resumed sync may pass discover first; the carry-over waits for its phase.
	b.begin()
	p := progressSnapshot{Phase: "discover", Total: 10}
	b.fillAt(now, &p)
	if p.BytesDone != 0 {
		t.Fatal("discover took the copy bytes", p.BytesDone)
	}
	// Restoring may begin the same phase twice; the count survives both.
	for range 2 {
		b.begin()
		p = progressSnapshot{Phase: "copy", Done: 85_100_000, Total: 98_660_000}
		b.fillAt(now, &p)
		if p.BytesDone != saved.BytesDone {
			t.Fatal("not carried over", p.BytesDone)
		}
	}
	p = progressSnapshot{Phase: "copy", Done: 85_100_000, Total: 98_660_000}
	b.fillAt(now, &p)
	if p.BytesDone != saved.BytesDone {
		t.Fatal("not carried over", p.BytesDone)
	}
	// Before the first new batch, the saved bytes/name gives the estimate.
	if want := int64(13_560_000 * 146_000); p.BytesLeftEstimate != want || p.BytesPerSecond != 0 {
		t.Fatal(p.BytesLeftEstimate, p.BytesPerSecond)
	}
	b.observeAt(now.Add(time.Second), "d", 10, 1_000_000)
	p = progressSnapshot{Phase: "copy", Done: 85_100_010, Total: 98_660_000}
	b.fillAt(now.Add(time.Second), &p)
	if p.BytesDone != saved.BytesDone+1_000_000 || p.BytesPerSecond != 1_000_000 {
		t.Fatal(p.BytesDone, p.BytesPerSecond)
	}
	// The count belongs to that phase; the next phase starts from zero.
	b.begin()
	p = progressSnapshot{Phase: "verify round 1", Round: 1, Total: 10}
	b.fillAt(now.Add(2*time.Second), &p)
	if p.BytesDone != 0 {
		t.Fatal(p.BytesDone)
	}
	// A different saved phase or round is never carried over.
	if err := atomicStateJSON(path, progressSnapshot{Phase: "fill", Round: 1, BytesDone: 7}); err != nil {
		t.Fatal(err)
	}
	b = newByteProgress(path)
	b.begin()
	p = progressSnapshot{Phase: "fill", Round: 2, Total: 10}
	b.fillAt(now, &p)
	if p.BytesDone != 0 {
		t.Fatal("round mismatch carried", p.BytesDone)
	}
}

// Progress files written by older releases have no byte fields; corrupt or
// missing files must not fail the run either. All start from zero.
func TestByteProgressOldStatesStartFromZero(t *testing.T) {
	dir := unsyncedStateDir(t)
	old := `{"waiting_for_target_health":false,"legacy_observation_adopted":0,"quarantined":0,"policy_skipped":0,"waiting_for_store":false,` +
		`"fresh_done_available":true,"fresh_done":5,"done":40,"total":100,"phase":"copy","round":0,"cursors":{},"names_discovered":0,` +
		`"names_verified":0,"names_filled":0,"names_copied":40,"holes":0,"names_per_second":2.5,"last_update":"2026-11-29T14:00:00Z","status":"interrupted"}`
	for name, content := range map[string]string{"old.json": old, "torn.json": `{"phase":"copy","done":4`, "empty.json": ""} {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
		b := newByteProgress(path)
		p := progressSnapshot{Phase: "copy", Done: 40, Total: 100}
		b.fillAt(time.Unix(1, 0), &p)
		if p.BytesDone != 0 || p.BytesLeftEstimate != -1 {
			t.Fatal(name, p.BytesDone, p.BytesLeftEstimate)
		}
		b.observeAt(time.Unix(2, 0), "d", 10, 100)
		b.fillAt(time.Unix(2, 0), &p)
		if p.BytesDone != 100 || p.BytesLeftEstimate != 60*10 {
			t.Fatal(name, p.BytesDone, p.BytesLeftEstimate)
		}
	}
	b := newByteProgress(filepath.Join(dir, "missing.json"))
	p := progressSnapshot{Phase: "copy"}
	b.fillAt(time.Unix(1, 0), &p)
	if p.BytesDone != 0 {
		t.Fatal(p.BytesDone)
	}
	// New fields stay readable by the older struct: they are additive only.
	data, err := json.Marshal(progressSnapshot{Phase: "copy", BytesDone: 9, BytesLeftEstimate: -1})
	if err != nil {
		t.Fatal(err)
	}
	var legacy struct {
		Done  int64  `json:"done"`
		Phase string `json:"phase"`
	}
	if err := json.Unmarshal(data, &legacy); err != nil || legacy.Phase != "copy" {
		t.Fatal(err, legacy)
	}
}

// The copy command's done bytes come from its journal, so a resume is exact.
func TestCopyJournalBytesSurviveResume(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "journal")
	j, err := openCopyJournal(path, "identity")
	if err != nil {
		t.Fatal(err)
	}
	if err := j.done("", "a", "b", 2, 3000, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := j.failed("", "c", 500, "boom"); err != nil {
		t.Fatal(err)
	}
	if err := j.done("", "d", "e", 2, 5000, time.Second); err != nil {
		t.Fatal(err)
	}
	if j.completedBytes != 8000 {
		t.Fatal(j.completedBytes)
	}
	j.close()
	j, err = openCopyJournal(path, "identity")
	if err != nil {
		t.Fatal(err)
	}
	defer j.close()
	if j.completedBytes != 8000 || j.completedNames != 4 {
		t.Fatal(j.completedBytes, j.completedNames)
	}
	c := &planFreeCopier{o: copyOptions{}, journal: j, progress: newCopyProgress(), bytes: newByteProgress("")}
	c.progress.total.Store(10)
	p := c.progressSnapshot()
	if p.BytesDone != 8000 {
		t.Fatal(p.BytesDone)
	}
	c.bytes.observe("", 2, 4000)
	p = c.progressSnapshot()
	if p.BytesLeftEstimate != 6*2000 {
		t.Fatal(p.BytesLeftEstimate)
	}
}

// bytesSync reports batch bytes the way nested copies do and can interrupt
// the run after a number of copy calls, as a restart would.
type bytesSync struct {
	*fakeSync
	mu          sync.Mutex
	perName     int64
	calls       int
	cancelAfter int
	cancel      context.CancelFunc
}

func (b *bytesSync) Copy(ctx context.Context, source, target string, names []string, journal string) (syncCopyResult, error) {
	if observe := copyBytesObserver(ctx); observe != nil {
		observe(source, len(names), b.perName*int64(len(names)))
	}
	b.mu.Lock()
	b.calls++
	calls := b.calls
	b.mu.Unlock()
	if calls == b.cancelAfter {
		b.cancel()
		return syncCopyResult{}, context.Canceled
	}
	return b.fakeSync.Copy(ctx, source, target, names, journal)
}

func TestSyncProgressFileCountsCopiedBytes(t *testing.T) {
	t.Parallel()
	f := newFakeSync()
	for _, n := range []string{"a.one", "a.two", "a.three", "a.four"} {
		f.put(syncD1, n, syncTestSchema)
	}
	o := syncOptions{to: syncT, from: []string{syncD1}, state: unsyncedStateDir(t), streams: 1, batch: 1, maxRounds: 2, noVerify: true,
		now: func() time.Time { return time.Unix(syncTestNow, 0) }}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := &bytesSync{fakeSync: f, perName: 1000, cancelAfter: 1, cancel: cancel}
	if err := runSync(ctx, o, b); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	read := func() progressSnapshot {
		var p progressSnapshot
		data, err := os.ReadFile(filepath.Join(o.state, "progress.json"))
		if err == nil {
			err = json.Unmarshal(data, &p)
		}
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	first := read()
	if first.Phase != "copy" || first.BytesDone <= 0 || first.BytesDone%1000 != 0 || first.BytesPerSecond != 0 {
		t.Fatalf("%+v", first)
	}
	// The resumed controller continues the saved count.
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	b = &bytesSync{fakeSync: f, perName: 1000, cancelAfter: 1, cancel: cancel}
	if err := runSync(ctx, o, b); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	second := read()
	if second.Phase != "copy" || second.BytesDone <= first.BytesDone {
		t.Fatalf("not carried over: %+v after %+v", second, first)
	}
}

func TestProgressMetricsPublishesBytes(t *testing.T) {
	t.Parallel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	lines := make(chan string, 200)
	go func() {
		for {
			c, e := listener.Accept()
			if e != nil {
				return
			}
			s := bufio.NewScanner(c)
			for s.Scan() {
				lines <- s.Text()
			}
			c.Close()
		}
	}()
	collect := func(n int) map[string]string {
		got := map[string]string{}
		for range n {
			select {
			case line := <-lines:
				parts := strings.Fields(line)
				got[parts[0]] = parts[1]
			case <-time.After(time.Second):
				t.Fatal("missing Graphite sample", got)
			}
		}
		return got
	}
	p := &progressMetrics{addr: listener.Addr().String(), prefix: "tools.storectl.runner.run.sync", phase: "starting", active: 1}
	p.observe("state/progress.json", progressSnapshot{Phase: "copy", Done: 85, Total: 100, Status: "running", Updated: time.Now(),
		BytesDone: 1_278_000, BytesPerSecond: 1000, BytesLeftEstimate: 1_970_000})
	p.send()
	got := collect(37)
	prefix := p.prefix + ".copy."
	if got[prefix+"bytes_done"] != "1.278e+06" || got[prefix+"bytes_per_second"] != "1000" || got[prefix+"bytes_left_estimate"] != "1.97e+06" {
		t.Fatal(got)
	}
	if got[p.prefix+".eta_bytes_seconds"] != "1970" {
		t.Fatal(got)
	}
	// Unknown estimate: -1, eta by bytes unknown; the old phase's byte rate
	// drops to zero like its names rate.
	p.observe("state/progress.json", progressSnapshot{Phase: "verify round 1", Round: 1, Done: 1, Total: 10, Status: "running", Updated: time.Now(), BytesLeftEstimate: -1})
	p.send()
	got = collect(40)
	if got[p.prefix+".verify_round_1.bytes_left_estimate"] != "-1" {
		t.Fatal(got)
	}
	if got[p.prefix+".verify_round_1.bytes_done"] != "0" || got[p.prefix+".eta_bytes_seconds"] != "-1" || got[prefix+"bytes_per_second"] != "0" {
		t.Fatal(got)
	}
	select {
	case line := <-lines:
		t.Fatal("unexpected extra sample", line)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestProgressMetricsETABytes(t *testing.T) {
	p := &progressMetrics{active: 1, code: 2}
	for _, c := range []struct{ rate, left, want float64 }{{100, 1000, 10}, {0, 1000, -1}, {100, -1, -1}, {0, 0, 0}} {
		if got := p.etaBytes(c.rate, c.left); got != c.want {
			t.Fatal(c, got)
		}
	}
	p.code = 9
	if got := p.etaBytes(100, 1000); got != -1 {
		t.Fatal("waiting", got)
	}
	p.code, p.active = 2, 0
	if got := p.etaBytes(100, 1000); got != -1 {
		t.Fatal("inactive", got)
	}
	p.code = 5
	if got := p.etaBytes(0, -1); got != 0 {
		t.Fatal("ready", got)
	}
}
