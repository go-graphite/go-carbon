package downsize

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
)

// changedFake reports donor activity like /v1/transfer/list?changed_since.
// A store absent from changed answers like an older server (no activity).
type changedFake struct {
	*fakeSync
	changed map[string]map[string]bool // store -> name -> written since T
	since   atomic.Int64
}

func (f *changedFake) ListChanged(ctx context.Context, store, prefix, after string, limit int, since int64) ([]string, []bool, error) {
	f.since.Store(since)
	names, err := f.List(ctx, store, prefix, after, limit)
	activity, ok := f.changed[store]
	if err != nil || !ok {
		return names, nil, err
	}
	flags := make([]bool, len(names))
	for i, n := range names {
		flags[i] = activity[n]
	}
	return names, flags, nil
}

// windowPoints returns the finest-archive points of name inside w.
func windowPoints(f *fakeSync, host, name string, w syncRange) map[int64]uint64 {
	out := map[int64]uint64{}
	for ts, v := range f.store(host).points[name][60] {
		if ts >= w.From && ts < w.Until {
			out[ts] = math.Float64bits(v)
		}
	}
	return out
}

// Differential: an unchanged name is skipped and counted, while a changed name
// (present or missing on the target) ends byte-identical to the donor in the
// window, exactly as a run without --changed-since fills it.
func TestSyncChangedSinceSkipsUnchangedFillsChangedIdentically(t *testing.T) {
	t.Parallel()
	w := syncRange{Name: "cutover", From: syncTestNow - 1200, Until: syncTestNow - 120}
	since := syncTestNow - 900
	schema := []syncArchive{{Step: 60, Points: 10000}}
	build := func() *changedFake {
		f := &changedFake{fakeSync: newFakeSync(), changed: map[string]map[string]bool{
			syncD1: {"changed": true, "missing.changed": true},
			syncD2: {"both.d2changed": true},
		}}
		put := func(host, name string, points map[int64]float64) {
			s := f.store(host)
			s.archives[name] = schema
			s.points[name] = map[int64]map[int64]float64{60: points}
		}
		donor := func(seed float64) map[int64]float64 {
			p := map[int64]float64{w.From - 60: seed}
			for ts := w.From; ts < w.Until; ts += 60 {
				p[ts] = seed + float64(ts%977)/7
			}
			p[w.From+120] = math.Copysign(0, -1)
			return p
		}
		put(syncD1, "changed", donor(1))
		put(syncD1, "unchanged", donor(2))
		put(syncD1, "missing.changed", donor(3))
		put(syncD1, "missing.unchanged", donor(4))
		put(syncD1, "both.d2changed", donor(5))
		put(syncD2, "both.d2changed", donor(5))
		// The target holds history before the window and one target-wins point.
		for _, n := range []string{"changed", "unchanged", "both.d2changed"} {
			put(syncT, n, map[int64]float64{w.From - 60: 99, w.From: 42})
		}
		return f
	}
	options := func(changedSince int64) syncOptions {
		return syncOptions{to: syncT, from: []string{syncD1, syncD2}, state: unsyncedStateDir(t), batch: 2, streams: 2, maxRounds: 3, windows: syncRanges{w}, sampleEvery: 1, changedSince: changedSince, now: func() time.Time { return time.Unix(syncTestNow, 0) }}
	}

	scoped, full := build(), build()
	o := options(since)
	if err := runSync(context.Background(), o, scoped); err != nil {
		t.Fatal(err)
	}
	if err := runSync(context.Background(), options(0), full); err != nil {
		t.Fatal(err)
	}
	if scoped.since.Load() != since {
		t.Fatal("donor activity not requested", scoped.since.Load())
	}
	for _, n := range []string{"changed", "missing.changed", "both.d2changed"} {
		got, want := windowPoints(scoped.fakeSync, syncT, n, w), windowPoints(full.fakeSync, syncT, n, w)
		if len(got) == 0 || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: scoped fill differs from full fill:\n%v\n%v", n, got, want)
		}
		donor := windowPoints(scoped.fakeSync, syncD1, n, w)
		for ts, bits := range donor {
			if ts == w.From && n != "missing.changed" {
				if math.Float64frombits(got[ts]) != 42 {
					t.Fatal("target-wins point overwritten", n)
				}
				continue
			}
			if got[ts] != bits {
				t.Fatalf("%s@%d: bits %x, donor %x", n, ts, got[ts], bits)
			}
		}
	}
	if got := windowPoints(scoped.fakeSync, syncT, "unchanged", w); len(got) != 1 {
		t.Fatal("unchanged name was filled", got)
	}
	if _, ok := scoped.store(syncT).archives["missing.unchanged"]; ok {
		t.Fatal("unchanged missing name was copied")
	}
	if got := windowPoints(full.fakeSync, syncT, "unchanged", w); len(got) < 10 {
		t.Fatal("control run did not fill the unchanged name", len(got))
	}

	journal, err := os.ReadFile(filepath.Join(o.state, "sync.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	var discovered []syncRow
	for _, line := range strings.Split(strings.TrimSpace(string(journal)), "\n") {
		var r syncRow
		if json.Unmarshal([]byte(line), &r) == nil && r.Kind == "discovered" {
			discovered = append(discovered, r)
		}
	}
	if len(discovered) != 1 || discovered[0].Unchanged != 2 || discovered[0].Names != 3 {
		t.Fatalf("discovered row: %+v", discovered)
	}
	var progress progressSnapshot
	data, err := os.ReadFile(filepath.Join(o.state, "progress.json"))
	if err != nil || json.Unmarshal(data, &progress) != nil || progress.UnchangedSince != 2 {
		t.Fatalf("progress.json unchanged count: %+v %v", progress.UnchangedSince, err)
	}

	// Resume keeps the scope; another --changed-since is another sync.
	copies := len(scoped.copies)
	if err := runSync(context.Background(), o, scoped); err != nil || len(scoped.copies) != copies {
		t.Fatal("resume redid work", err, len(scoped.copies), copies)
	}
	moved := o
	moved.changedSince = since - 60
	if err := runSync(context.Background(), moved, scoped); err == nil || !strings.Contains(err.Error(), "sync.jsonl") {
		t.Fatal("changed --changed-since reused the state", err)
	}
	plain := o
	plain.changedSince = 0
	if err := runSync(context.Background(), plain, scoped); err == nil {
		t.Fatal("dropping --changed-since reused the state")
	}
}

// A donor that cannot report activity keeps every name it holds in scope.
func TestSyncChangedSinceFallsBackToFullScope(t *testing.T) {
	t.Parallel()
	w := syncRange{Name: "cutover", From: syncTestNow - 600, Until: syncTestNow - 120}
	f := &changedFake{fakeSync: newFakeSync(), changed: map[string]map[string]bool{syncD1: {}}}
	schema := []syncArchive{{Step: 60, Points: 10000}}
	for host, name := range map[string]string{syncD1: "d1.unchanged", syncD2: "d2.unknown"} {
		s := f.store(host)
		s.archives[name] = schema
		s.points[name] = map[int64]map[int64]float64{60: {w.From: 7}}
	}
	o := syncOptions{to: syncT, from: []string{syncD1, syncD2}, state: unsyncedStateDir(t), batch: 2, streams: 2, maxRounds: 3, windows: syncRanges{w}, sampleEvery: 1, changedSince: w.From, now: func() time.Time { return time.Unix(syncTestNow, 0) }}
	if err := runSync(context.Background(), o, f); err != nil {
		t.Fatal(err)
	}
	if _, ok := f.store(syncT).archives["d2.unknown"]; !ok {
		t.Fatal("name from a donor without activity listing was skipped")
	}
	if _, ok := f.store(syncT).archives["d1.unchanged"]; ok {
		t.Fatal("unchanged name copied")
	}
}

// The donor endpoint reports stored activity, unknown activity and queued
// cache points as changed; an older server's plain array means "cannot tell".
func TestSyncListChangedLive(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var clock atomic.Int64
	clock.Store(testMetricNow - 3600)
	s, err := store.Open("/db", store.Options{ExactBlocks: true, CacheSize: 1 << 20, MemTableSize: 1 << 20, SyncInterval: time.Hour, Now: func() time.Time { return time.Unix(clock.Load(), 0) }}.WithFS(vfs.NewMem()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	write := func(name string, create bool) {
		if create {
			if _, err := s.Create(ctx, store.MetricConfig{Name: name, Retentions: []store.Retention{{Step: 10, Count: 1024}}, AggregationMethod: store.Average}); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.UpdateMany(ctx, name, []store.Point{{Timestamp: testMetricNow - 3600, Value: float64(clock.Load() % 101)}}); err != nil {
			t.Fatal(err)
		}
	}
	write("a.idle", true)
	write("b.late", true)
	write("d.queued", true)
	since := testMetricNow - 60
	clock.Store(since)
	write("b.late", false) // a late write of an old timestamp is a change
	write("c.new", true)
	var queued atomic.Bool
	s.SetTransferPending(func(name string) bool { return queued.Load() && name == "d.queued" })
	donor := httptest.NewServer(nativeControllerService(t, s))
	defer donor.Close()
	b := newSyncLiveBackend(syncLiveOptions{})
	check := func(since int64, want []bool) {
		t.Helper()
		names, changed, err := b.ListChanged(ctx, donor.URL, "", "", 10000, since)
		if err != nil || !reflect.DeepEqual(names, []string{"a.idle", "b.late", "c.new", "d.queued"}) || !reflect.DeepEqual(changed, want) {
			t.Fatalf("since %d: %v %v %v", since, names, changed, err)
		}
	}
	check(since, []bool{false, true, true, false})
	check(since+1, []bool{false, false, false, false})
	check(testMetricNow-7200, []bool{true, true, true, true})
	queued.Store(true)
	check(since, []bool{false, true, true, true})
	// Paging keeps names and flags aligned.
	names, changed, err := b.ListChanged(ctx, donor.URL, "", "a.idle", 2, since)
	if err != nil || !reflect.DeepEqual(names, []string{"b.late", "c.new"}) || !reflect.DeepEqual(changed, []bool{true, true}) {
		t.Fatal(names, changed, err)
	}
	resp, err := http.Get(donor.URL + "/v1/transfer/list?changed_since=-1")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatal("invalid changed_since accepted", resp.StatusCode)
	}

	old := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]string{"x", "y"})
	}))
	defer old.Close()
	names, changed, err = b.ListChanged(ctx, old.URL, "", "", 10000, since)
	if err != nil || !reflect.DeepEqual(names, []string{"x", "y"}) || changed != nil {
		t.Fatal("older server fallback", names, changed, err)
	}
}

func TestSyncChangedSinceFlag(t *testing.T) {
	t.Parallel()
	window := []string{"--window", "cutover:1799990000:1800000000", "--no-full-history"}
	c, err := parseSyncCommand(syncCLIArgs(t, append(window, "--changed-since", "2027-01-15T00:00:00Z")...))
	if err != nil || c.sync.changedSince != 1799971200 || c.policy(1).ChangedSince != 1799971200 {
		t.Fatal(c.sync.changedSince, err)
	}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--changed-since", "1799971200"}, "requires --window --no-full-history"},
		{[]string{"--window", "w:1799990000:1800000000", "--changed-since", "1799971200"}, "requires --window --no-full-history"},
		{append(window, "--changed-since", "1799971200", "--ready"), "READY attests every name"},
		{append(window, "--changed-since", "1800000000"), "nothing could change"},
		{append(window, "--changed-since", "yesterday"), "Unix seconds or RFC3339"},
	} {
		if _, err := parseSyncCommand(syncCLIArgs(t, tc.args...)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%v: %v", tc.args, err)
		}
	}

	// Saved with the flag: resume keeps it and refuses another value.
	if err := c.saveConfig(); err != nil {
		t.Fatal(err)
	}
	resumed, err := parseSyncCommand([]string{"--resume", c.sync.state})
	if err != nil || resumed.sync.changedSince != 1799971200 {
		t.Fatal("resume lost --changed-since", resumed.sync.changedSince, err)
	}
	if _, err := parseSyncCommand([]string{"--resume", c.sync.state, "--changed-since", "1799971100"}); err == nil || !strings.Contains(err.Error(), "cannot change scope") {
		t.Fatal("resume accepted another --changed-since", err)
	}

	// Saved without it: no key, so the state also resumes with older builds.
	plain, err := parseSyncCommand(syncCLIArgs(t, window...))
	if err != nil {
		t.Fatal(err)
	}
	if err := plain.saveConfig(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(plain.sync.state, "config.json"))
	if err != nil || strings.Contains(string(data), "changed-since") {
		t.Fatalf("config.json names --changed-since: %s %v", data, err)
	}
	if _, err := parseSyncCommand([]string{"--resume", plain.sync.state, "--changed-since", "1799971200"}); err == nil || !strings.Contains(err.Error(), "cannot change scope") {
		t.Fatal("resume added --changed-since to an existing state", err)
	}
}
