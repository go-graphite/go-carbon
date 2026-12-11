package downsize

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Immutable during a scan; hooks inject latency, cancellation and failures into
// the same Info/window-proof calls used by the real proof-stamp implementation.
type scopeProofBackend struct {
	syncBackend
	tokens map[string]map[string]string
	infos  map[string]map[string][]syncArchive
	hook   func(context.Context, string, string, []string) error
}

func (b *scopeProofBackend) Info(ctx context.Context, host string, names []string) (map[string][]syncArchive, error) {
	if b.hook != nil {
		if err := b.hook(ctx, "info", host, names); err != nil {
			return nil, err
		}
	}
	out := map[string][]syncArchive{}
	for _, n := range names {
		if schema := b.infos[host][n]; schema != nil {
			out[n] = schema
		}
	}
	return out, nil
}

func (b *scopeProofBackend) Proofs(ctx context.Context, host string, names []string) ([]string, error) {
	proofs, _, err := b.WindowProofsPresence(ctx, host, names, 0, 0)
	return proofs, err
}

func (b *scopeProofBackend) WindowProofs(ctx context.Context, host string, names []string, from, until int64) ([]string, error) {
	proofs, _, err := b.WindowProofsPresence(ctx, host, names, from, until)
	return proofs, err
}

func (b *scopeProofBackend) WindowProofsPresence(ctx context.Context, host string, names []string, _, _ int64) ([]string, []bool, error) {
	if b.hook != nil {
		if err := b.hook(ctx, "proof", host, names); err != nil {
			return nil, nil, err
		}
	}
	proofs, absent := make([]string, len(names)), make([]bool, len(names))
	for i, n := range names {
		proofs[i] = b.tokens[host][n]
		absent[i] = proofs[i] == "absent"
	}
	return proofs, absent, nil
}

func scopeRescanFixture(tb testing.TB, count int) (*syncer, *scopeProofBackend) {
	tb.Helper()
	state := tb.TempDir()
	backend := &scopeProofBackend{tokens: map[string]map[string]string{}, infos: map[string]map[string][]syncArchive{}}
	for _, host := range []string{syncT, syncD1} {
		backend.tokens[host] = map[string]string{}
		backend.infos[host] = map[string][]syncArchive{}
	}
	var union strings.Builder
	for i := range count {
		n := fmt.Sprintf("metric.%05d", i)
		fmt.Fprintf(&union, "%s\t1\t1\n", n)
		for _, host := range []string{syncT, syncD1} {
			backend.tokens[host][n] = "before"
			backend.infos[host][n] = []syncArchive{{60, 100}}
		}
	}
	if err := os.WriteFile(filepath.Join(state, "union.tsv"), []byte(union.String()), 0600); err != nil {
		tb.Fatal(err)
	}
	file, err := os.Create(filepath.Join(state, "verification-frontier.bin"))
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { _ = file.Close() })
	s := &syncer{
		o: syncOptions{state: state, to: syncT, from: []string{syncD1}, batch: 16, streams: 1,
			rescanAll: true, windows: syncRanges{{"w", 100, 200}}, now: func() time.Time { return time.Unix(syncTestNow, 0) }},
		b: backend, frontier: &syncFrontier{file: file, key: "test"},
		sum: syncSummary{Discovered: count}, resume: syncPhasePosition{Phase: "complete", Done: int64(count), Total: int64(count), Complete: true},
	}
	s.frontier.scope.Now = syncTestNow
	var names []string
	for i := range count {
		names = append(names, fmt.Sprintf("metric.%05d", i))
	}
	stamps, err := s.proofStamps(context.Background(), names)
	if err != nil {
		tb.Fatal(err)
	}
	for i, n := range names {
		record := s.frontier.record(n, stamps[i])
		if _, err := file.WriteAt(record[:], int64(i)*32); err != nil {
			tb.Fatal(err)
		}
	}
	return s, backend
}

// Keep the pre-pipeline traversal as an independent serial oracle, including
// catalog IDs, ownership filtering, unknown stamps and short frontier records.
func serialScopeRescan(ctx context.Context, s *syncer) ([]string, error) {
	source := s.unionSource()
	defer source.close()
	var selected []string
	for {
		var names []string
		var ids []int64
		for len(names) < s.o.batch {
			name, mask, err := source.next()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return nil, err
			}
			if s.ownsSyncName(name, mask) {
				names, ids = append(names, name), append(ids, source.id())
			}
		}
		if len(names) == 0 {
			return selected, nil
		}
		stamps, err := s.proofStamps(ctx, names)
		if err != nil {
			return nil, err
		}
		for i, n := range names {
			var record [32]byte
			if _, err := s.frontier.file.ReadAt(record[:], ids[i]*32); err != nil && !errors.Is(err, io.EOF) {
				return nil, err
			}
			if stamps[i] == (syncProof{}) || record != s.frontier.record(n, stamps[i]) {
				selected = append(selected, n)
			}
		}
	}
}

func TestSyncScopeRescanDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	const cases = 128
	for trial := range cases {
		t.Run(fmt.Sprint(trial), func(t *testing.T) {
			count := rng.Intn(200)
			s, b := scopeRescanFixture(t, count)
			s.o.batch, s.o.streams = 1+rng.Intn(35), rng.Intn(33)
			if trial%2 == 0 {
				s.o.verifyStreams = 1 + rng.Intn(32) // overrides --streams
			}
			if trial%3 == 0 {
				s.owner = func(n string) bool { return n[len(n)-1]%3 != 0 }
			}
			s.o.sourceScope = trial%4 == 0
			var union strings.Builder
			for i := range count {
				n := fmt.Sprintf("metric.%05d", i)
				fmt.Fprintf(&union, "%s\t%d\t1\n", n, rng.Intn(2))
				switch rng.Intn(7) {
				case 0: // unchanged
				case 1:
					b.tokens[syncT][n] = "changed"
				case 2: // known absence is a proof, but differs from the old one
					b.tokens[syncD1][n] = "absent"
					delete(b.infos[syncD1], n)
				case 3: // unknown proof always reopens
					b.tokens[syncT][n] = ""
				case 4:
					b.infos[syncT][n] = []syncArchive{{60, 101}}
				case 5:
					if _, err := s.frontier.file.WriteAt([]byte{0xff}, int64(i)*32+20); err != nil {
						t.Fatal(err)
					}
				case 6: // matching absence must remain reusable
					b.tokens[syncT][n] = "absent"
					delete(b.infos[syncT], n)
					stamps, err := s.proofStamps(context.Background(), []string{n})
					if err != nil {
						t.Fatal(err)
					}
					record := s.frontier.record(n, stamps[0])
					if _, err := s.frontier.file.WriteAt(record[:], int64(i)*32); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := os.WriteFile(s.unionPath(), []byte(union.String()), 0600); err != nil {
				t.Fatal(err)
			}
			if trial%5 == 0 {
				if err := s.frontier.file.Truncate(int64(count/2)*32 + 3); err != nil {
					t.Fatal(err)
				}
			}
			want, err := serialScopeRescan(context.Background(), s)
			if err != nil {
				t.Fatal(err)
			}
			// Perturb completion order without mutating the proof state.
			b.hook = func(ctx context.Context, _, _ string, names []string) error {
				if names[0][len(names[0])-1]%3 == 0 {
					return scopeCallDelay(ctx, 50*time.Microsecond)
				}
				return nil
			}
			got, err := s.scanChangedScope(context.Background())
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("batch=%d streams=%d verify=%d: got %v, want %v; err=%v", s.o.batch, s.o.streams, s.o.verifyStreams, got, want, err)
			}
		})
	}
	t.Logf("differential: %d randomized cases identical", cases)
}

func scopeCallDelay(ctx context.Context, latency time.Duration) error {
	timer := time.NewTimer(latency)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// A blocked first result must not hide another worker's failure or strand any
// workers. Also assert the configured pool size, including its minimum of one.
func TestSyncScopeRescanStopsWorkers(t *testing.T) {
	for _, streams := range []int{0, 1, 4, 32} {
		for _, fail := range []bool{false, true} {
			t.Run(fmt.Sprintf("streams%d/error%v", streams, fail), func(t *testing.T) {
				s, b := scopeRescanFixture(t, 256)
				s.o.batch, s.o.streams, s.o.verifyStreams = 1, 2, streams
				if streams == 0 {
					s.o.streams = 0
				}
				workers := max(1, s.o.verifyConcurrency())
				started := make(chan struct{}, workers)
				release := make(chan struct{})
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				sentinel := errors.New("proof failed")
				var active, peak atomic.Int64
				b.hook = func(ctx context.Context, kind, host string, names []string) error {
					if kind != "proof" || host != syncT {
						return nil
					}
					n := active.Add(1)
					defer active.Add(-1)
					for old := peak.Load(); n > old; old = peak.Load() {
						if peak.CompareAndSwap(old, n) {
							break
						}
					}
					started <- struct{}{}
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-release:
						if fail && (workers == 1 || names[0] != "metric.00000") {
							return sentinel
						}
						<-ctx.Done() // keep first batch blocked when a peer fails
						return ctx.Err()
					}
				}
				done := make(chan error, 1)
				go func() { _, err := s.scanChangedScope(ctx); done <- err }()
				for range workers {
					select {
					case <-started:
					case <-time.After(5 * time.Second):
						t.Fatal("configured worker pool did not start")
					}
				}
				want := error(context.Canceled)
				if fail {
					want = sentinel
					close(release)
				} else {
					cancel()
				}
				select {
				case err := <-done:
					if !errors.Is(err, want) || active.Load() != 0 || peak.Load() != int64(workers) {
						t.Fatalf("err=%v active=%d peak=%d, want %v and %d workers", err, active.Load(), peak.Load(), want, workers)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("scan did not cancel and join all workers")
				}
			})
		}
	}
}

func TestSyncScopeRescanAdmissionBound(t *testing.T) {
	s, b := scopeRescanFixture(t, 256)
	s.o.batch, s.o.streams = 1, 4
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	started := make(chan struct{}, 256)
	var calls atomic.Int64
	b.hook = func(ctx context.Context, kind, host string, names []string) error {
		if kind == "proof" && host == syncT {
			calls.Add(1)
			started <- struct{}{}
			if names[0] == "metric.00000" {
				<-ctx.Done()
				return ctx.Err()
			}
		}
		return nil
	}
	done := make(chan error, 1)
	go func() { _, err := s.scanChangedScope(ctx); done <- err }()
	for range 2 * s.o.streams {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("pipeline did not fill")
		}
	}
	select {
	case <-started:
		t.Fatal("slow first batch allowed more than 2*N batches in flight")
	case <-time.After(30 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) || calls.Load() != int64(2*s.o.streams) {
			t.Fatalf("err=%v calls=%d", err, calls.Load())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("bounded pipeline did not stop")
	}
}

func TestSyncScopeRescanReadErrors(t *testing.T) {
	for _, frontier := range []bool{false, true} {
		t.Run(fmt.Sprint(frontier), func(t *testing.T) {
			s, _ := scopeRescanFixture(t, 4)
			if frontier {
				_ = s.frontier.file.Close()
			} else if err := os.WriteFile(s.unionPath(), []byte("invalid\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := s.scanChangedScope(context.Background()); err == nil {
				t.Fatal("read failure silently accepted")
			}
		})
	}
}

func TestSyncScopeRescanPreservesCompleteProgress(t *testing.T) {
	s, _ := scopeRescanFixture(t, 32)
	s.o.streams = 4
	s.prog.phase, s.prog.total, s.prog.durableFloor = "complete", 32, 32
	s.prog.done.Store(32)
	out, err := os.CreateTemp(t.TempDir(), "events-")
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	original := os.Stdout
	outputMu.Lock()
	os.Stdout = out
	outputMu.Unlock()
	defer func() { outputMu.Lock(); os.Stdout = original; outputMu.Unlock() }()
	_, err = s.scanChangedScope(context.Background())
	outputMu.Lock()
	os.Stdout = original
	outputMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if s.prog.phase != "complete" || s.prog.total != 32 || s.prog.done.Load() != 32 || s.prog.durableFloor != 32 || s.resume.Phase != "complete" {
		t.Fatal("rescan reset completed-phase progress")
	}
	data, err := os.ReadFile(out.Name())
	if err != nil {
		t.Fatal(err)
	}
	type rescanProgress struct {
		Event    string  `json:"event"`
		Phase    string  `json:"phase"`
		Scanned  int     `json:"names_scanned"`
		Total    int     `json:"total"`
		Rate     float64 `json:"names_per_second"`
		Complete bool    `json:"complete"`
	}
	var events []rescanProgress
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var progress rescanProgress
		if err := json.Unmarshal([]byte(line), &progress); err != nil {
			t.Fatal(err)
		}
		if progress.Event == "sync_scope_rescan_progress" {
			events = append(events, progress)
		}
	}
	if len(events) != 2 || events[0].Complete || events[0].Scanned != 0 || !events[1].Complete || events[1].Scanned != 32 || events[1].Total != 32 || events[1].Rate <= 0 || events[1].Phase != "complete" {
		t.Fatalf("rescan progress missing or misleading: %+v", events)
	}
}

func BenchmarkSyncScopeRescanLatency(b *testing.B) {
	for _, streams := range []int{1, 32} {
		b.Run(fmt.Sprintf("streams%d", streams), func(b *testing.B) {
			const names = 4096
			s, backend := scopeRescanFixture(b, names)
			s.o.streams = streams
			backend.hook = func(ctx context.Context, _, _ string, _ []string) error {
				return scopeCallDelay(ctx, 5*time.Millisecond)
			}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				selected, err := s.scanChangedScope(context.Background())
				if err != nil || len(selected) != 0 {
					b.Fatalf("changed=%d err=%v", len(selected), err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(names*b.N)/b.Elapsed().Seconds(), "names/s")
		})
	}
}
