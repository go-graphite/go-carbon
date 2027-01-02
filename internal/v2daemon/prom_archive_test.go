package v2daemon

import (
	"bytes"
	"math"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/histogram"
)

// spec: Restarting a compact catalog with a writer seal cache retires 0 of its 1 recovered cached inputs outside the cache's own policy.
func TestPerfCompactWriterCacheRecovery(t *testing.T) {
	root := t.TempDir()
	catalog := &promCompactCatalog{}
	catalog.through.Store(1)
	store := &PrometheusStore{
		id: v2part.PartID{1}, checkpoints: filepath.Join(root, "checkpoints"),
		archive: promArchive{through: 1, compact: catalog}, writerCache: &promWriterCache{budget: 1 << 20},
	}
	file := promRecoveryFile{path: filepath.Join(root, "seal"), sequence: 1}
	name := string(prom.AppendValidatedName(nil, "sample", "metric", nil))
	head, _, err := prompart.PrepareFloatHead(map[string][]prom.WriteSeries{
		"sample": {{Name: name, Data: []points.Point{{Timestamp: archiveTestDay, Value: 1}}}},
	})
	require(t, err)
	seal, err := prompart.PublishFloatSeal(t.Context(), file.path, store.id, 1, 1, head, false)
	require(t, err)
	require(t, seal.Close())
	before, err := promWriterSealBytes(file.path)
	require(t, err)
	if before == 0 {
		t.Fatal("fixture has no cached payload")
	}
	store.pruneRecoveredArchives([]promRecoveryFile{file})
	after, err := promWriterSealBytes(file.path)
	require(t, err)
	if after != before {
		t.Fatalf("recovery retained %d of %d cached payload bytes", after, before)
	}
}

func TestPrometheusArchiveCatchUp(t *testing.T) {
	const backlog = 256
	root := t.TempDir()
	p := &PrometheusStore{
		id:          v2part.PartID{1},
		parts:       filepath.Join(root, "seals"),
		checkpoints: filepath.Join(root, "checkpoints"),
		reader:      prompart.NewFloatReader(prompart.ReaderOptions{}),
		archive: promArchive{
			dir:    filepath.Join(root, "archives"),
			policy: &PrometheusArchivePolicy{Interval: 15 * time.Minute, MinAge: 2 * time.Hour},
		},
	}
	t.Cleanup(func() { require(t, p.reader.Close()) })
	for _, dir := range []string{p.parts, p.archive.dir, filepath.Join(root, "reference")} {
		require(t, os.Mkdir(dir, 0700))
	}
	now := time.UnixMilli(archiveTestDay + int64((3*time.Hour)/time.Millisecond))
	name := string(prom.AppendValidatedName(nil, "one", "metric", nil))
	for last := uint64(1); last <= backlog+2; last++ {
		ms := archiveTestDay + int64(last)
		if last > backlog {
			ms = now.UnixMilli() + int64(last)
		}
		batch := []prom.WriteSeries{{Name: name, Data: []points.Point{{Timestamp: ms, Value: float64(last)}}}}
		head, _, err := prompart.PrepareFloatHead(map[string][]prom.WriteSeries{"one": batch})
		require(t, err)
		file := promRecoveryFile{path: filepath.Join(p.parts, promSequence("seal", last)), sequence: last}
		seal, err := prompart.PublishFloatSeal(t.Context(), file.path, p.id, last, last, head, false)
		require(t, err)
		p.installRecoveredSeal(file, last, seal)
	}
	read := func() []byte {
		rows, err := p.reader.Select(t.Context(), prom.SelectRequest{Tenant: "one", Start: archiveTestDay, End: now.UnixMilli() + backlog + 2})
		require(t, err)
		if len(rows) != 1 || len(rows[0].Samples) != backlog+2 {
			t.Fatalf("unexpected Select result: %d series", len(rows))
		}
		var body bytes.Buffer
		require(t, prom.WriteSelectResponse(t.Context(), &body, rows))
		return body.Bytes()
	}
	want := read()
	step := func() {
		t.Helper()
		if p.archive.pending == nil {
			t.Fatal("expected another archive build")
		}
		result := <-p.archive.pending
		require(t, result.err)
		if len(result.inputs) != 8 {
			t.Fatalf("original batch size changed: %d", len(result.inputs))
		}
		if !bytes.Equal(read(), want) {
			t.Fatal("Select changed before archive install")
		}
		inputs := make([]prompart.FloatSeal, len(result.inputs))
		for i, input := range result.inputs {
			inputs[i] = input.view
		}
		last := result.inputs[len(inputs)-1].file.sequence
		ref, committed, err := prompart.PublishFloatArchive(t.Context(), filepath.Join(root, "reference", promSequence("archive", last)),
			p.id, result.inputs[0].first, last, inputs, p.indexed, nil)
		require(t, err)
		require(t, ref.Close())
		if !committed || ref.ManifestDigest() != result.view.ManifestDigest() {
			t.Fatal("catch-up changed the archive identity for the same seals")
		}
		p.finishArchive(result)
		if !bytes.Equal(read(), want) {
			t.Fatal("Select changed after archive install")
		}
		p.continueArchive()
	}
	p.startArchive(now)
	p.archive.window.remaining = backlog/2 - promArchiveBatchInputs // Force a second tick.
	for range backlog / (2 * promArchiveBatchInputs) {
		step()
	}
	if p.archive.pending != nil || p.archive.through != backlog/2 {
		t.Fatal("archive exceeded its input budget")
	}
	p.startArchive(now)
	p.archive.window.bytes = 1
	step()
	if p.archive.pending != nil || p.archive.through != backlog/2+promArchiveBatchInputs {
		t.Fatal("archive exceeded its byte budget")
	}
	p.startArchive(now)
	p.archive.window.deadline = time.Now().Add(-time.Second)
	step()
	if p.archive.pending != nil || p.archive.through != backlog/2+2*promArchiveBatchInputs {
		t.Fatal("archive started more work after the tick deadline")
	}
	p.startArchive(now)
	for p.archive.pending != nil {
		step()
	}
	if p.archive.through != backlog || len(p.archive.recent) != 2 {
		t.Fatal("catch-up removed live seals or left eligible seals")
	}
	for last := uint64(1); last <= backlog+2; last++ {
		entries, err := os.ReadDir(filepath.Join(p.parts, promSequence("seal", last)))
		require(t, err)
		dirs := 0
		for _, entry := range entries {
			if entry.IsDir() {
				dirs++
			}
		}
		if (dirs == 0) != (last <= backlog) {
			t.Fatalf("seal %d: unexpected retained payload", last)
		}
	}
}

const archiveTestDay = 86400000
const archiveTestStale = 0x7ff0000000000002

func archiveTestConfig(root string) PrometheusConfig {
	return PrometheusConfig{
		Path: root, SealInterval: time.Hour, OutOfOrderWindow: time.Minute,
		Reader:  prompart.ReaderOptions{BlocksCacheBytes: 1 << 20},
		Archive: &PrometheusArchivePolicy{Interval: time.Hour},
	}
}

func openArchiveTest(t *testing.T, cfg PrometheusConfig) *PrometheusStore {
	t.Helper()
	p, err := OpenPrometheusStore(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func closeArchiveTest(t *testing.T, p *PrometheusStore) {
	t.Helper()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
}

func archiveTestWrite(t *testing.T, p *PrometheusStore, ts int64, bits uint64) {
	t.Helper()
	name := string(prom.AppendValidatedName(nil, "one", "metric", nil))
	batch := []prom.WriteSeries{{Name: name, Data: []points.Point{{Timestamp: ts, Value: math.Float64frombits(bits)}}}}
	if reject, err := p.AppendPrometheus(t.Context(), "one", batch); reject != nil || err != nil {
		t.Fatalf("append %d: rejected=%v err=%v", ts, reject, err)
	}
}

type archiveBitSample struct {
	ts   int64
	bits uint64
}

func archiveTestRead(t *testing.T, p *PrometheusStore, want ...archiveBitSample) {
	t.Helper()
	rows, err := p.Reader().Select(t.Context(), prom.SelectRequest{Tenant: "one", Start: archiveTestDay - 100, End: archiveTestDay + 100,
		Matchers: []prom.Matcher{{Name: "__name__", Value: "metric", Type: "="}}})
	if err != nil || len(rows) != 1 {
		t.Fatalf("select got %d rows: %v", len(rows), err)
	}
	got := make([]archiveBitSample, 0, len(rows[0].Samples))
	for _, sample := range rows[0].Samples {
		got = append(got, archiveBitSample{sample.Timestamp, math.Float64bits(sample.Value)})
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("read got %#v, want %#v", got, want)
	}
}

func waitArchiveTestFile(t *testing.T, path string) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		if _, err := os.Stat(path); err == nil {
			return
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", path)
}

func TestPrometheusArchiveCrash(t *testing.T) {
	if root := os.Getenv("GO_CARBON_TEST_ARCHIVE_ROOT"); root != "" {
		runArchiveCrashChild(t, root, os.Getenv("GO_CARBON_TEST_ARCHIVE_STAGE"))
		return
	}

	t.Parallel()
	base := []archiveBitSample{{archiveTestDay - 1, 1 << 63}, {archiveTestDay, archiveTestStale}}
	seed := archiveTestConfig(t.TempDir())
	for _, sample := range base {
		p := openArchiveTest(t, seed)
		archiveTestWrite(t, p, sample.ts, sample.bits)
		closeArchiveTest(t, p)
	}
	for _, boundary := range []string{"head", "sealed", "before-rename", "after-rename", "term-before-rename", "term-after-rename"} {
		t.Run(boundary, func(t *testing.T) {
			root := t.TempDir()
			// Each child mutates a private copy of the same two sealed inputs.
			require(t, os.CopyFS(filepath.Join(root, "prometheus"), os.DirFS(filepath.Join(seed.Path, "prometheus"))))
			cfg := archiveTestConfig(root)
			log, err := os.Create(filepath.Join(t.TempDir(), "child.log"))
			if err != nil {
				t.Fatal(err)
			}
			defer log.Close()
			child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPrometheusArchiveCrash$")
			child.Env = append(os.Environ(), "GO_CARBON_TEST_ARCHIVE_ROOT="+root, "GO_CARBON_TEST_ARCHIVE_STAGE="+boundary)
			child.Stdout, child.Stderr = log, log
			if err := child.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if child.ProcessState == nil {
					_ = child.Process.Kill()
					_ = child.Wait()
				}
				if t.Failed() {
					raw, _ := os.ReadFile(log.Name())
					t.Log(string(raw))
				}
			})
			waitArchiveTestFile(t, filepath.Join(root, "ready"))
			sig := syscall.SIGKILL
			if strings.HasPrefix(boundary, "term-") {
				sig = syscall.SIGTERM
			}
			if err := child.Process.Signal(sig); err != nil {
				t.Fatal(err)
			}
			if err := child.Wait(); (err != nil) != (sig == syscall.SIGKILL) {
				t.Fatalf("child exit: %v", err)
			}

			// Turning off maintenance still opens the committed archives.
			cfg.Archive = nil
			p := openArchiveTest(t, cfg)
			want := append([]archiveBitSample(nil), base...)
			if boundary == "head" || boundary == "sealed" {
				want = append(want, archiveBitSample{archiveTestDay + 1, math.Float64bits(42)})
			}
			archiveTestRead(t, p, want...)
			archive := filepath.Join(root, "prometheus", "archive", promSequence("archive", 2))
			committed := boundary == "after-rename" || strings.HasPrefix(boundary, "term-")
			_, err = os.Stat(archive)
			if (err == nil) != committed {
				t.Fatalf("archive publication = %v, want committed %v", err, committed)
			}
			if _, err := os.Stat(archive + ".tmp"); !os.IsNotExist(err) {
				t.Fatalf("unfinished archive survived: %v", err)
			}
			if committed {
				parts, err := os.ReadDir(filepath.Join(root, "prometheus", "parts", promSequence("seal", 1)))
				if err != nil || len(parts) != 1 || parts[0].Name() != "seal.json" {
					t.Fatalf("recent sample payloads remained after recovery: %v %v", parts, err)
				}
				closeArchiveTest(t, p)
				checkpoint := filepath.Join(root, "prometheus", "checkpoints", promSequence("seal", 1), promCheckpointName)
				if err := os.Remove(checkpoint); err != nil {
					t.Fatal(err)
				}
				archiveTestRead(t, openArchiveTest(t, cfg), want...)
			}
		})
	}
}

func runArchiveCrashChild(t *testing.T, root, boundary string) {
	cfg := archiveTestConfig(root)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGTERM)
	defer signal.Stop(sig)
	reached := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	stage := strings.TrimPrefix(boundary, "term-")
	switch stage {
	case "sealed":
		cfg.SealMaxRows = 1
	case "before-rename", "after-rename":
		cfg.Archive.Interval = time.Millisecond
		cfg.Archive.stage = func(current string) {
			if current == stage {
				close(reached)
				<-release
			}
		}
	}
	p := openArchiveTest(t, cfg)
	want := []archiveBitSample{{archiveTestDay - 1, 1 << 63}, {archiveTestDay, archiveTestStale}}
	switch stage {
	case "sealed", "head":
		archiveTestWrite(t, p, archiveTestDay+1, math.Float64bits(42))
		want = append(want, archiveBitSample{archiveTestDay + 1, math.Float64bits(42)})
		if stage == "sealed" {
			waitArchiveTestFile(t, filepath.Join(p.checkpointDir(3), promCheckpointName))
		}
	default:
		select {
		case <-reached:
		case <-time.After(2 * time.Second):
			t.Fatal("archive did not reach transaction boundary")
		}
	}
	archiveTestRead(t, p, want...)
	if err := os.WriteFile(filepath.Join(root, "ready"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-sig:
		unblock()
		closeArchiveTest(t, p)
	case <-time.After(4 * time.Second):
		unblock()
		t.Fatal("archive child did not receive signal")
	}
}

func TestPrometheusArchiveOverlapAndFreeze(t *testing.T) {
	cfg := archiveTestConfig(t.TempDir())
	cfg.Cutover = map[string]int64{"one": archiveTestDay}
	p := openArchiveTest(t, cfg)
	name := string(prom.AppendValidatedName(nil, "one", "metric", nil))
	batch := []prom.WriteSeries{{Name: name, Data: []points.Point{{Timestamp: archiveTestDay - 1, Value: 19},
		{Timestamp: archiveTestDay, Value: 1}, {Timestamp: archiveTestDay + 2, Value: 4}}}}
	rejected, err := p.AppendPrometheus(t.Context(), "one", batch)
	if err != nil || rejected == nil || !strings.Contains(rejected.Error(), "precedes the writable cutover") {
		t.Fatalf("cutover write = (%v, %v)", rejected, err)
	}
	archiveTestWrite(t, p, archiveTestDay, math.Float64bits(3))
	archiveTestWrite(t, p, archiveTestDay, math.Float64bits(3))
	archiveTestWrite(t, p, archiveTestDay, math.Float64bits(2))
	archiveTestWrite(t, p, archiveTestDay+1, math.Float64bits(2))
	typedName := string(prom.AppendValidatedName(nil, "one", "typed", nil))
	writeHist := func(ts int64, count uint64) {
		t.Helper()
		h := &histogramwire.Histogram{Timestamp: ts, Int: &histogram.Histogram{Count: count, ZeroCount: count, Sum: float64(count)}}
		batch := []prom.WriteSeries{{Name: typedName, Samples: []prom.SelectSample{{Timestamp: ts, Histogram: h}}}}
		if reject, err := p.AppendPrometheus(t.Context(), "one", batch); reject != nil || err != nil {
			t.Fatalf("append histogram: rejected=%v err=%v", reject, err)
		}
	}
	writeHist(archiveTestDay, 1)
	writeHist(archiveTestDay+2, 4)
	writeHist(archiveTestDay, 3)
	want := []archiveBitSample{{archiveTestDay, math.Float64bits(3)}, {archiveTestDay + 1, math.Float64bits(2)}, {archiveTestDay + 2, math.Float64bits(4)}}
	archiveTestRead(t, p, want...)
	closeArchiveTest(t, p)
	p = openArchiveTest(t, cfg)
	archiveTestWrite(t, p, archiveTestDay+3, math.Float64bits(5))
	writeHist(archiveTestDay+3, 5)
	closeArchiveTest(t, p)
	want = append(want, archiveBitSample{archiveTestDay + 3, math.Float64bits(5)})
	cfg.Archive.Interval = time.Millisecond
	p = openArchiveTest(t, cfg)
	for stop := time.Now().Add(2 * time.Second); ; {
		entries, err := os.ReadDir(p.archive.dir)
		if err != nil || time.Now().After(stop) {
			t.Fatalf("archive never published: %v %v", entries, err)
		}
		if len(entries) == 1 && !strings.HasSuffix(entries[0].Name(), ".tmp") {
			break
		}
		time.Sleep(time.Millisecond)
	}
	check := func() {
		t.Helper()
		archiveTestRead(t, p, want...)
		req := prom.SelectRequest{Tenant: "one", Start: archiveTestDay, End: archiveTestDay + 3,
			Matchers: []prom.Matcher{{Name: "__name__", Value: "typed", Type: "="}}}
		rows, err := p.Reader().Select(t.Context(), req)
		if err != nil || len(rows) != 1 || len(rows[0].Samples) != 3 {
			t.Fatalf("typed archive rows = %v, %v", rows, err)
		}
		for i, s := range rows[0].Samples {
			if s.Histogram == nil || s.Histogram.Int == nil || s.Histogram.Int.Count != uint64(3+i) {
				t.Fatalf("archive histogram %d: %+v", i, s)
			}
		}
	}
	check()
	closeArchiveTest(t, p)
	p = openArchiveTest(t, cfg)
	check()
	closeArchiveTest(t, p)

	cfg.Cutover["one"]++
	if other, err := OpenPrometheusStore(t.Context(), cfg); err == nil || !strings.Contains(err.Error(), "masks acknowledged samples") {
		if other != nil {
			_ = other.Close()
		}
		t.Fatalf("advanced cutover masking a native ACK: %v", err)
	}
}
