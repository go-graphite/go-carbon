package v2daemon

import (
	"errors"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
)

const checkpointTenant = "test"
const checkpointFloat = uint64(0x8000000000000000)

func checkpointTestConfig(path string) PrometheusConfig {
	return PrometheusConfig{
		Path: path, RetireJournal: true, SealInterval: time.Hour, MaxExemplars: 8,
		Reader: prompart.ReaderOptions{BlocksCacheBytes: 1 << 20},
	}
}

func appendCheckpointTestWrite(t *testing.T, store *PrometheusStore, ts int64) {
	t.Helper()
	name := string(prom.AppendValidatedName(nil, checkpointTenant, "gauge", nil))
	data := publicprom.AuxiliaryBatch{
		Metadata: []publicprom.MetricMetadata{{Type: 2, MetricFamilyName: "gauge", Help: "test gauge"}},
		Series: []publicprom.ExemplarSeries{{
			Labels: []publicprom.Label{{Name: "__name__", Value: "gauge"}},
			Exemplars: []publicprom.Exemplar{{
				Labels: []publicprom.Label{{Name: "trace_id", Value: "abc"}}, Value: 7, Timestamp: ts,
			}},
		}},
	}
	rejected, err := store.AppendPrometheusTyped(t.Context(), checkpointTenant, []prom.WriteSeries{{
		Name: name, Data: []points.Point{{Timestamp: ts, Value: math.Float64frombits(checkpointFloat)}},
	}}, data, time.Now())
	if err != nil || rejected != nil {
		t.Fatalf("append: %v, %v", err, rejected)
	}
}

func verifyCheckpointTestWrites(t *testing.T, store *PrometheusStore, timestamps ...int64) {
	t.Helper()
	req := prom.SelectRequest{Tenant: checkpointTenant, Start: 0, End: 10000,
		Matchers: []prom.Matcher{{Name: "__name__", Value: "gauge", Type: "="}}}
	rows, err := store.Reader().Select(t.Context(), req)
	if err != nil || len(rows) != 1 || len(rows[0].Samples) != len(timestamps) {
		t.Fatalf("select = %v, %v", rows, err)
	}
	for i, point := range rows[0].Samples {
		if point.Timestamp != timestamps[i] || math.Float64bits(point.Value) != checkpointFloat {
			t.Fatalf("sample %d = (%d, %x)", i, point.Timestamp, math.Float64bits(point.Value))
		}
	}
	aux := publicprom.AuxiliaryRequest{Tenant: checkpointTenant, Limit: -1, Start: 0, End: 10000,
		Matchers: [][]publicprom.Matcher{{{Name: "__name__", Value: "gauge", Type: "="}}}}
	metadata, err := store.ReadPromAuxiliary(t.Context(), aux, true)
	if err != nil || len(metadata.Metadata) != 1 || metadata.Metadata[0].Help != "test gauge" {
		t.Fatalf("metadata = %v, %v", metadata, err)
	}
	native, err := store.ReadPromNativeMetadata(t.Context(), aux)
	if err != nil || len(native) != 0 {
		t.Fatalf("process-local metadata after restart = %v, %v", native, err)
	}
	exemplars, err := store.ReadPromAuxiliary(t.Context(), aux, false)
	if err != nil || len(exemplars.Series) != 1 || len(exemplars.Series[0].Exemplars) != len(timestamps) {
		t.Fatalf("exemplars = %v, %v", exemplars, err)
	}
	var actual []int64
	for _, exemplar := range exemplars.Series[0].Exemplars {
		actual = append(actual, exemplar.Timestamp)
	}
	if !reflect.DeepEqual(actual, timestamps) {
		t.Fatalf("exemplar timestamps: %v, want %v", actual, timestamps)
	}
	stats, err := store.ReadPromUserStats(t.Context(), checkpointTenant)
	if err != nil || stats.NumSeries != 1 {
		t.Fatalf("user stats = %v, %v", stats, err)
	}
}

func TestPrometheusCheckpointCrashBoundaries(t *testing.T) {
	if stage := os.Getenv("GO_CARBON_TEST_CHECKPOINT_STAGE"); stage != "" {
		cfg := checkpointTestConfig(os.Getenv("GO_CARBON_TEST_CHECKPOINT_ROOT"))
		var started, continueCheckpoint chan struct{}
		if stage == "uncovered-tail" {
			cfg.SealMaxRows = 2
			started, continueCheckpoint = make(chan struct{}), make(chan struct{})
		}
		cfg.checkpointStage = func(at string) {
			if started != nil && at == "before-checkpoint" {
				close(started)
				<-continueCheckpoint
			}
			if at == stage || started != nil && at == "journal-unlinked" {
				if err := syscall.Kill(os.Getpid(), syscall.SIGKILL); err != nil {
					panic(err)
				}
			}
		}
		store, err := OpenPrometheusStore(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		appendCheckpointTestWrite(t, store, 1000)
		appendCheckpointTestWrite(t, store, 2000)
		if started != nil {
			select {
			case <-started:
			case <-time.After(5 * time.Second):
				t.Fatal("seal did not start")
			}
			appendCheckpointTestWrite(t, store, 3000)
			close(continueCheckpoint)
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		t.Fatal("configured checkpoint stage was not reached")
	}

	for _, stage := range []string{"before-checkpoint", "before-rename", "after-rename", "retirement-marked", "journal-unlinked", "uncovered-tail"} {
		t.Run(stage, func(t *testing.T) {
			cfg := checkpointTestConfig(t.TempDir())
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestPrometheusCheckpointCrashBoundaries$")
			cmd.Env = append(os.Environ(), "GO_CARBON_TEST_CHECKPOINT_STAGE="+stage, "GO_CARBON_TEST_CHECKPOINT_ROOT="+cfg.Path)
			out, err := cmd.CombinedOutput()
			var exited *exec.ExitError
			if !errors.As(err, &exited) || exited.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("child did not reach %s: %v\n%s", stage, err, out)
			}
			journal := filepath.Join(cfg.Path, "prometheus", "input-log")
			before, err := promRecoveryFiles(journal, "request", false)
			if err != nil {
				t.Fatal(err)
			}
			want := 2
			if stage == "journal-unlinked" {
				want = 1
			}
			if len(before) != want {
				t.Fatalf("before recovery: %d groups, want %d", len(before), want)
			}
			if stage == "uncovered-tail" && before[1].sequence != 3 {
				t.Fatal("retirement removed a group beyond the checkpoint")
			}
			store, err := OpenPrometheusStore(t.Context(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			want = 0
			if stage == "uncovered-tail" {
				verifyCheckpointTestWrites(t, store, 1000, 2000, 3000)
				want = 1
			} else {
				verifyCheckpointTestWrites(t, store, 1000, 2000)
			}
			after, err := promRecoveryFiles(journal, "request", false)
			if err != nil || len(after) != want || want == 1 && after[0].sequence != 3 {
				t.Fatalf("after recovery: %v, %v", after, err)
			}
		})
	}
}

func TestPrometheusCheckpointFreshRestoreAndCorruptSuffix(t *testing.T) {
	cfg := checkpointTestConfig(t.TempDir())
	open := func() *PrometheusStore {
		t.Helper()
		store, err := OpenPrometheusStore(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := store.Close(); err != nil {
				t.Error(err)
			}
		})
		return store
	}
	first := open()
	appendCheckpointTestWrite(t, first, 1000)
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	// Restore owner identity, native seals and checkpoints in a fresh root.
	// Its journal was never populated.
	fresh := t.TempDir()
	if err := os.CopyFS(filepath.Join(fresh, "prometheus"), os.DirFS(filepath.Join(cfg.Path, "prometheus"))); err != nil {
		t.Fatal(err)
	}
	indexes, err := filepath.Glob(filepath.Join(fresh, "prometheus", "checkpoints", "seal-*", "*.mmap"))
	if err != nil || len(indexes) != 1 {
		t.Fatalf("checkpoint indexes = %v, %v", indexes, err)
	}
	if err := os.Remove(indexes[0]); err != nil {
		t.Fatal(err)
	}
	cfg.Path = fresh
	cfg.RetireJournal = false
	second := open()
	verifyCheckpointTestWrites(t, second, 1000)
	appendCheckpointTestWrite(t, second, 2000)
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	report, err := VerifyPrometheusCheckpoint(t.Context(), fresh)
	if err != nil || report.Through != 2 || report.JournalRetired != 1 || report.TailJournalGroups != 0 {
		t.Fatalf("verify = %+v, %v", report, err)
	}
	path := filepath.Join(second.checkpointDir(2), promCheckpointName)
	if err := os.WriteFile(path, []byte("damaged tail checkpoint"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyPrometheusCheckpoint(t.Context(), fresh); err == nil {
		t.Fatal("offline verifier accepted a corrupt checkpoint")
	}

	cfg.RetireJournal = true
	third := open()
	verifyCheckpointTestWrites(t, third, 1000, 2000)
	if err := third.Close(); err != nil {
		t.Fatal(err)
	}
	report, err = VerifyPrometheusCheckpoint(t.Context(), fresh)
	if err != nil || report.Through != 2 || report.JournalRetired != 2 {
		t.Fatalf("verify rebuilt suffix = %+v, %v", report, err)
	}
	if err := os.WriteFile(path, []byte("damaged retired checkpoint"), 0600); err != nil {
		t.Fatal(err)
	}
	if failed, err := OpenPrometheusStore(t.Context(), cfg); err == nil {
		failed.Close()
		t.Fatal("opened a store whose retired journal has a corrupt checkpoint")
	}
}
