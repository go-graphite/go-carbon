package downsize

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const readySamplePeriodPoint = syncTestNow - 8*86400
const readySampleWeekPoint = syncTestNow - 3*86400
const readySampleDayPoint = syncTestNow - 2*3600

func readySampleFixture(t *testing.T, n int) (*readyFixture, syncOptions, syncReadyOptions, []string) {
	t.Helper()
	f, o, r := newReadyFixture(t, 0)
	o.from = []string{syncD1}
	r.period = syncRanges{{"period", readySamplePeriodPoint, readySamplePeriodPoint + 3600}}
	candidates := make(map[string]bool, n)
	var catalog strings.Builder
	f.store(syncT)
	f.store(syncD1)
	for i := range n {
		name := fmt.Sprintf("sample.metric.%04d", i)
		candidates[name] = true
		fmt.Fprintf(&catalog, "%s\t1\t1\n", name)
	}
	names := readySortedSample(candidates)
	schema := []syncArchive{{Step: 3600, Points: 24 * 10}}
	for i, name := range names {
		points := map[int64]float64{}
		if i < 39 || i >= 100 && i < 111 {
			points[readySampleDayPoint] = 4
		}
		if i >= 39 && i < 49 {
			points[readySampleWeekPoint] = 3
		}
		if i < 44 || i >= 100 && i < 111 {
			points[readySamplePeriodPoint] = 2
		}
		for _, host := range []string{syncT, syncD1} {
			store := f.store(host)
			store.archives[name] = schema
			store.points[name] = map[int64]map[int64]float64{3600: points}
		}
	}
	if err := os.WriteFile(filepath.Join(o.state, "union.tsv"), []byte(catalog.String()), 0600); err != nil {
		t.Fatal(err)
	}
	return f, o, r, names
}

func TestReadySampleExpandsSparseCohorts(t *testing.T) {
	f, o, r, names := readySampleFixture(t, 160)
	report := readyReport{Counts: map[string]readyCount{}}
	if err := readyChecks(t.Context(), o, r, f, o.state, &report); err != nil {
		t.Fatal(err)
	}
	if len(report.Reasons) != 0 || !reflect.DeepEqual(report.Sample, names[:111]) || report.PolicyNames != 160 {
		t.Fatalf("reasons=%v sample size=%d policy names=%d", report.Reasons, len(report.Sample), report.PolicyNames)
	}
	for key, want := range map[string]int{
		"period " + syncD1: 50, "history " + syncD1: 55, "readback 86400": 50, "readback 604800": 60,
	} {
		if got := report.Counts[key].Names; got != want {
			t.Errorf("%s checked %d names with data, want %d", key, got, want)
		}
	}
}

func TestReadyReadbackDailySingleton(t *testing.T) {
	const step = 86400
	const name = "sample.daily"
	point := int64((syncTestNow/step - 1) * step)
	window := syncRange{"readback", point - step/2, point + step/2}
	for _, test := range []struct {
		name         string
		changedValue bool
		wantMissing  int
	}{
		{name: "matching"},
		{name: "value changed between reads", changedValue: true, wantMissing: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, o, r := newReadyFixture(t, 0)
			f.put(syncT, name, []syncArchive{{Step: step, Points: 4}})
			var reads int
			f.read = func(series syncSeries) syncSeries {
				reads++
				if len(series.Values) == 1 {
					series.Step = 0
				} else if test.changedValue {
					series.Values[len(series.Values)-1]++
				}
				return series
			}
			row, _, err := readyReadbackCompare(t.Context(), o, r, f, name, window)
			if err != nil || reads != 2 || row.Points != 1 || row.Missing != test.wantMissing || row.StepMismatch != test.wantMissing || row.ValueMismatch != 0 {
				t.Fatalf("reads=%d counts=%+v err=%v", reads, row, err)
			}
		})
	}
}

func TestReadySampleCandidateLimit(t *testing.T) {
	f, o, r, names := readySampleFixture(t, readyMaxSample+1)
	plan, err := planReadySample(t.Context(), o, r, f, o.state, "test", nil)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(plan.Target, names[:readyMaxSample]) || !reflect.DeepEqual(plan.Donors[0].Names, names[:readyMaxSample]) {
		t.Fatalf("ranked candidates: %d from target, %d from donor", len(plan.Target), len(plan.Donors[0].Names))
	}
}

func TestReadySampleReportsExhaustedCandidates(t *testing.T) {
	f, o, r, names := readySampleFixture(t, 125)
	for _, name := range names {
		for _, host := range []string{syncD1, syncT} {
			f.store(host).points[name][3600] = nil
		}
	}
	report := readyReport{Counts: map[string]readyCount{}}
	if err := readyChecks(t.Context(), o, r, f, o.state, &report); err != nil {
		t.Fatal(err)
	}
	reasons := strings.Join(report.Reasons, "\n")
	if len(report.Sample) != len(names) || len(report.Reasons) != 4 ||
		!strings.Contains(reasons, "0 names with data; require 50 (checked 125 candidates)") ||
		!strings.Contains(reasons, "readback 86400 minimum/parity failure: {Names:0") {
		t.Fatalf("sample size=%d, reasons=%s", len(report.Sample), reasons)
	}
}

type readySampleWatch struct {
	*redoReadyHarness
	stop      context.CancelFunc
	stopName  string
	readbacks map[string]int64
	policies  atomic.Int64
}

func (b *readySampleWatch) Policies(ctx context.Context, store string, names []string) (map[string]readyPolicy, error) {
	b.policies.Add(int64(len(names)))
	return b.redoReadyHarness.Policies(ctx, store, names)
}

func (b *readySampleWatch) Readback(ctx context.Context, base, name string, from, until int64) (syncSeries, error) {
	if name == b.stopName && b.stop != nil {
		b.stop()
		return syncSeries{}, ctx.Err()
	}
	b.readbacks[fmt.Sprintf("%s/%d", name, until-from)] = until
	return b.redoReadyHarness.Readback(ctx, base, name, from, until)
}

func TestReadySampleResumeKeepsPlanAndCompletedReads(t *testing.T) {
	f, o, r := redoReadyFixture(t)
	b := &readySampleWatch{redoReadyHarness: f, readbacks: map[string]int64{}}
	// The fixture has 100 names; select an interior rank to stop after some
	// read-back receipts have been committed.
	names := map[string]bool{}
	for i := range 100 {
		names[fmt.Sprintf("metric.%03d", i)] = true
	}
	stopName := readySortedSample(names)[50]
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	b.stop = cancel
	b.stopName = stopName
	err := runSyncReady(ctx, &o, r, b, func() error { return runSync(ctx, o, b) })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted run returned %v", err)
	}
	first := readReadyReport(t, o.state)
	done := b.readbacks
	before := f.snapshot()
	if len(done) != 100 || len(first.Sample) != 100 {
		t.Fatalf("completed reads=%d sample size=%d", len(done), len(first.Sample))
	}
	// Simulate a torn final receipt, and advance wall time past the old
	// read-back endpoint. Resume must use the recorded window and next name.
	logPath := filepath.Join(o.state, "ready-sample.jsonl")
	log, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := log.WriteString("{\"name\":")
	if err := errors.Join(writeErr, log.Close()); err != nil {
		t.Fatal(err)
	}
	b.stop = nil
	b.readbacks = map[string]int64{}
	b.policies.Store(0)
	o.now = func() time.Time { return time.Unix(syncTestNow+7200, 0) }
	if err := runSyncReady(t.Context(), &o, r, b, func() error {
		t.Fatal("resumed completed verification")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	final := readReadyReport(t, o.state)
	if final.Verdict != "READY" || !reflect.DeepEqual(first.Sample, final.Sample) {
		t.Fatalf("resumed sample size=%d verdict=%s", len(final.Sample), final.Verdict)
	}
	if b.policies.Load() != 0 || len(b.readbacks) != 100 {
		t.Fatalf("policy names read=%d after resume, new read-back calls=%d", b.policies.Load(), len(b.readbacks))
	}
	for call, count := range f.snapshot() {
		if call.Store != syncT && count != before[call] {
			t.Fatalf("replayed donor read or copy: %+v", call)
		}
	}
	for key, until := range b.readbacks {
		if _, repeated := done[key]; repeated || until != syncTestNow-3600 {
			t.Fatalf("repeated read-back or moved its window: %s until %d", key, until)
		}
	}
}

func TestReadySampleKeepsNamedFailuresAndCapsReasons(t *testing.T) {
	f, o, r, names := readySampleFixture(t, 160)
	f.read = func(series syncSeries) syncSeries {
		series.Step *= 2
		return series
	}
	report := readyReport{Counts: map[string]readyCount{}}
	if err := readyChecks(t.Context(), o, r, f, o.state, &report); err != nil {
		t.Fatal(err)
	}
	if len(report.SampleFailures) != 110 || len(report.Reasons) != 23 {
		t.Fatalf("sample failures=%d reasons=%v", len(report.SampleFailures), report.Reasons)
	}
	first := report.SampleFailures[0]
	if first.Gate != "readback 86400" || first.Name != names[0] || first.ReferenceStep != 3600 ||
		first.ObservedStep != 7200 || first.StepMismatch != 1 || first.Missing != 1 ||
		first.FirstDifferingTimestamp != readySampleDayPoint || first.Window.Until != syncTestNow-3600 {
		t.Fatalf("first failure: %+v", first)
	}
	if report.Reasons[len(report.Reasons)-1] != "90 more sample failures in ready.json" {
		t.Fatal(report.Reasons)
	}
	var checked readyReport
	path := filepath.Join(o.state, "ready.json")
	for i := range report.SampleFailures {
		report.SampleFailures[i].Name += strings.Repeat("x", 600)
	}
	if err := atomicStateJSON(path, report); err != nil {
		t.Fatal(err)
	}
	if err := readReadyReportJSON(path, &checked); err != nil || len(checked.SampleFailures) != len(report.SampleFailures) {
		t.Fatalf("large report did not reload: %d failures, %v", len(checked.SampleFailures), err)
	}
}

func TestReadySampleCountsValueMismatchSeparately(t *testing.T) {
	got, failure := readyCompareSeries(syncSeries{100, 10, []float64{1, 2}},
		syncSeries{100, 10, []float64{1, 3}}, syncRange{"window", 100, 120}, 0, true)
	if got != (readyCount{Names: 1, Points: 2, ValueMismatch: 1}) || failure.FirstDifferingTimestamp != 110 {
		t.Fatalf("counts=%+v failure=%+v", got, failure)
	}
}

func TestReadySampleNamesDirectStoreFailure(t *testing.T) {
	f, o, r, names := readySampleFixture(t, 160)
	name := names[0]
	f.store(syncT).points[name][3600] = map[int64]float64{readySampleDayPoint: 4}
	report := readyReport{Counts: map[string]readyCount{}}
	if err := readyChecks(t.Context(), o, r, f, o.state, &report); err != nil {
		t.Fatal(err)
	}
	if len(report.SampleFailures) != 2 {
		t.Fatal(report.SampleFailures)
	}
	failure := report.SampleFailures[1]
	if failure.Gate != "period "+syncD1 || failure.Name != name || failure.Window != r.period[0] ||
		failure.Missing != 1 || failure.FirstDifferingTimestamp != readySamplePeriodPoint {
		t.Fatalf("period failure: %+v", failure)
	}
}
