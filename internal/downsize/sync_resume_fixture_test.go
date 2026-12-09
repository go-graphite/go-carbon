package downsize

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/pprof"
	"slices"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// resumeFixture is a data-free sync backend for resume cost: sources hold a
// sorted catalog, the target holds what Copy imported. Imports are counted so
// a resumed run can prove it repeated nothing outside in-flight waves.
type resumeFixture struct {
	mu        sync.Mutex
	catalog   map[string][]string // store -> sorted names
	target    string
	imported  map[string]int // name -> import count
	copies    atomic.Int64
	stopAfter int64 // cancel after this many Copy calls (0 = never)
	cancel    context.CancelFunc
	firstCopy chan struct{}
	once      sync.Once
}

func resumeFixtureName(i int) string {
	// Long, prefix-heavy names like production catalogs (~110 bytes).
	return fmt.Sprintf("infra.osquery.metrics.five_minutely.production.aws.region-%02d.kubernetes.ip-10-58-%03d.osqueryd.numeric.m%09d", i%7, i%251, i)
}

func newResumeFixture(sources []string, names int) *resumeFixture {
	f := &resumeFixture{catalog: map[string][]string{}, target: "http://target:4242", imported: map[string]int{}, firstCopy: make(chan struct{})}
	for i, src := range sources {
		var own []string
		for n := range names {
			if n%len(sources) == i || n%5 == 0 { // some names on both sources
				own = append(own, resumeFixtureName(n))
			}
		}
		sort.Strings(own)
		f.catalog[src] = own
	}
	return f
}

func (f *resumeFixture) List(_ context.Context, store, prefix, after string, limit int) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var names []string
	if store == f.target {
		for n := range f.imported {
			names = append(names, n)
		}
		slices.Sort(names)
	} else {
		names = f.catalog[store]
	}
	at := sort.Search(len(names), func(i int) bool { return names[i] > after })
	return slices.Clone(names[at:min(len(names), at+min(limit, 100000))]), nil
}

func (f *resumeFixture) Info(_ context.Context, store string, names []string) (map[string][]syncArchive, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string][]syncArchive, len(names))
	for _, n := range names {
		if store == f.target {
			if f.imported[n] > 0 {
				out[n] = syncTestSchema
			}
			continue
		}
		if _, ok := slices.BinarySearch(f.catalog[store], n); ok {
			out[n] = syncTestSchema
		}
	}
	return out, nil
}

func (f *resumeFixture) Fetch(context.Context, string, []string, int64, int64) (map[string]syncSeries, error) {
	return map[string]syncSeries{}, nil
}

func (f *resumeFixture) Digest(context.Context, string, []string, int64, int64) (map[string][]syncDigest, error) {
	return nil, errSyncNoDigest
}

func (f *resumeFixture) Copy(ctx context.Context, _, _ string, names []string, _ string) (syncCopyResult, error) {
	f.once.Do(func() { close(f.firstCopy) })
	if n := f.copies.Add(1); f.stopAfter > 0 && n > f.stopAfter {
		f.cancel()
		return syncCopyResult{}, ctx.Err()
	}
	f.mu.Lock()
	for _, n := range names {
		f.imported[n]++
	}
	f.mu.Unlock()
	return syncCopyResult{Copied: len(names)}, nil
}

func resumeFixtureOptions(state string, streams, batch int) syncOptions {
	return syncOptions{to: "http://target:4242", from: []string{"http://s0:4242", "http://s1:4242"}, state: state, streams: streams, batch: batch, maxRounds: 1, noVerify: true,
		now: func() time.Time { return time.Unix(syncTestNow, 0) }}
}

// TestSyncResumeFixtureMatchesUninterrupted is the differential test: an
// interrupted and resumed copy imports exactly the names of an uninterrupted
// run, each once, and the resume repeats no completed wave.
func TestSyncResumeFixtureMatchesUninterrupted(t *testing.T) {
	t.Parallel()
	// With four names per wave the two donors still produce 13 and 9
	// waves, including a short tail on each. All three cuts leave work.
	const names, streams, batch = 83, 4, 1
	whole := newResumeFixture([]string{"http://s0:4242", "http://s1:4242"}, names)
	if err := runSync(context.Background(), resumeFixtureOptions(unsyncedStateDir(t), streams, batch), whole); err != nil {
		t.Fatal(err)
	}
	for _, stop := range []int64{1, 7, 19} {
		t.Run(strconv.FormatInt(stop, 10), func(t *testing.T) {
			t.Parallel()
			state := unsyncedStateDir(t)
			f := newResumeFixture([]string{"http://s0:4242", "http://s1:4242"}, names)
			ctx, cancel := context.WithCancel(context.Background())
			f.stopAfter, f.cancel = stop, cancel
			if err := runSync(ctx, resumeFixtureOptions(state, streams, batch), f); err == nil {
				t.Fatal("interrupted run finished")
			}
			cancel()
			before := len(f.imported)
			f.stopAfter = 0
			if err := runSync(context.Background(), resumeFixtureOptions(state, streams, batch), f); err != nil {
				t.Fatal(err)
			}
			if len(f.imported) != len(whole.imported) {
				t.Fatalf("resumed target has %d names, uninterrupted %d", len(f.imported), len(whole.imported))
			}
			for n, c := range f.imported {
				if whole.imported[n] == 0 {
					t.Fatalf("resumed run imported extra name %s", n)
				}
				if c != 1 {
					t.Fatalf("%s imported %d times (before resume %d names)", n, c, before)
				}
			}
		})
	}
}

// TestSyncResumeFixtureCost measures resume cost on a large fixture; run with
// STORECTL_RESUME_FIXTURE_NAMES=1000000 (and STORECTL_RESUME_FIXTURE_PROFILE=cpu.out).
func TestSyncResumeFixtureCost(t *testing.T) {
	total, _ := strconv.Atoi(os.Getenv("STORECTL_RESUME_FIXTURE_NAMES"))
	if total == 0 {
		t.Skip("set STORECTL_RESUME_FIXTURE_NAMES")
	}
	const streams, batch = 16, 500
	state := os.Getenv("STORECTL_RESUME_FIXTURE_STATE")
	if state == "" {
		state = t.TempDir()
	}
	src := []string{"http://s0:4242", "http://s1:4242"}
	f := newResumeFixture(src, total)
	waves := int64(total / (streams * batch))
	ctx, cancel := context.WithCancel(context.Background())
	f.stopAfter, f.cancel = waves*85/100, cancel
	started := time.Now()
	if err := runSync(ctx, resumeFixtureOptions(state, streams, batch), f); err == nil {
		t.Fatal("interrupted run finished")
	}
	cancel()
	journal, _ := os.Stat(filepath.Join(state, "sync.jsonl"))
	t.Logf("initial run %.1fs, %d copies, journal %d MB", time.Since(started).Seconds(), f.copies.Load(), journal.Size()>>20)
	done := len(f.imported)
	f.stopAfter, f.firstCopy, f.once = 0, make(chan struct{}), sync.Once{}
	if p := os.Getenv("STORECTL_RESUME_FIXTURE_PROFILE"); p != "" {
		out, err := os.Create(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := pprof.StartCPUProfile(out); err != nil {
			t.Fatal(err)
		}
		defer out.Close()
	}
	resumed := time.Now()
	ctx, cancel = context.WithCancel(context.Background())
	defer cancel()
	errc := make(chan error, 1)
	go func() { errc <- runSync(ctx, resumeFixtureOptions(state, streams, batch), f) }()
	select {
	case <-f.firstCopy:
	case err := <-errc:
		t.Fatalf("resume ended before copying: %v", err)
	}
	firstCopy := time.Since(resumed)
	pprof.StopCPUProfile()
	if err := <-errc; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	t.Logf("RESUME names=%d done_before=%d waves=%d journal_mb=%d time_to_first_copy=%.3fs total=%.3fs", total, done, waves, journal.Size()>>20, firstCopy.Seconds(), time.Since(resumed).Seconds())
}

// TestSyncResumeFixtureAcrossBuilds resumes a state interrupted by another
// build: run it with STORECTL_RESUME_FIXTURE_XPHASE=interrupt on the old build
// and =resume on the new one, both with STORECTL_RESUME_FIXTURE_XSTATE=DIR.
func TestSyncResumeFixtureAcrossBuilds(t *testing.T) {
	state, phase := os.Getenv("STORECTL_RESUME_FIXTURE_XSTATE"), os.Getenv("STORECTL_RESUME_FIXTURE_XPHASE")
	if state == "" {
		t.Skip("set STORECTL_RESUME_FIXTURE_XSTATE and STORECTL_RESUME_FIXTURE_XPHASE")
	}
	const names, streams, batch = 3000, 4, 25
	src := []string{"http://s0:4242", "http://s1:4242"}
	f := newResumeFixture(src, names)
	ledger := filepath.Join(state, "fixture-imported.json")
	switch phase {
	case "interrupt":
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		f.stopAfter, f.cancel = 7, cancel
		if err := runSync(ctx, resumeFixtureOptions(state, streams, batch), f); err == nil {
			t.Fatal("interrupted run finished")
		}
		data, err := json.Marshal(f.imported)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(ledger, data, 0o600); err != nil {
			t.Fatal(err)
		}
	case "resume":
		data, err := os.ReadFile(ledger)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(data, &f.imported); err != nil {
			t.Fatal(err)
		}
		before := len(f.imported)
		if err := runSync(context.Background(), resumeFixtureOptions(state, streams, batch), f); err != nil {
			t.Fatal(err)
		}
		whole := newResumeFixture(src, names)
		if err := runSync(context.Background(), resumeFixtureOptions(t.TempDir(), streams, batch), whole); err != nil {
			t.Fatal(err)
		}
		if len(f.imported) != len(whole.imported) {
			t.Fatalf("resumed target has %d names, uninterrupted %d", len(f.imported), len(whole.imported))
		}
		for n, c := range f.imported {
			if whole.imported[n] == 0 || c != 1 {
				t.Fatalf("%s imported %d times, uninterrupted %d", n, c, whole.imported[n])
			}
		}
		t.Logf("CROSS resumed %d -> %d names, each imported once", before, len(f.imported))
	default:
		t.Fatalf("unknown phase %q", phase)
	}
}
