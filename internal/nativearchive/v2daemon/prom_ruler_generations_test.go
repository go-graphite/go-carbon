package v2daemon

import (
	"crypto/sha256"
	"errors"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/rulergen"
	"github.com/go-graphite/go-carbon/points"
)

func rulerTestStamp(epoch, batch uint64, tick int64, deadline time.Time) rulergen.Stamp {
	return rulergen.Stamp{Group: sha256.Sum256([]byte("group")), Epoch: epoch, Tick: tick, Batch: batch, Expires: deadline.UnixNano()}
}

func appendRulerTest(t *testing.T, owner *PrometheusStore, stamp rulergen.Stamp, wire string, samples ...points.Point) error {
	t.Helper()
	var rows []prom.WriteSeries
	if len(samples) != 0 {
		name := string(prom.AppendValidatedName(nil, "one", "metric", nil))
		rows = []prom.WriteSeries{{Name: name, Data: samples}}
	}
	rejected, err := owner.AppendPrometheusRuler(t.Context(), "one", rows, time.Now(), stamp, sha256.Sum256([]byte(wire)), nil)
	return errors.Join(rejected, err)
}

func TestRulerGenerationAdmissionAndRecovery(t *testing.T) {
	for _, mode := range []string{"journal", "checkpoint", "retired-checkpoint"} {
		t.Run(mode, func(t *testing.T) {
			now := time.Unix(100, 0)
			cfg := PrometheusConfig{
				Path: t.TempDir(), RulerGenerations: true, RetireJournal: mode == "retired-checkpoint",
				SealInterval: time.Hour, rulerNow: func() time.Time { return now },
			}
			owner := openJournalTestStore(t, cfg)
			deadline := now.Add(time.Second)
			first := rulerTestStamp(1, 1, 100, deadline)
			require := func(want error, got error) {
				t.Helper()
				if !errors.Is(got, want) {
					t.Fatalf("want %v, got %v", want, got)
				}
			}
			require(nil, appendRulerTest(t, owner, first, "first", points.Point{Timestamp: 1, Value: 1}))
			partial := rulerTestStamp(1, 2, 100, deadline)
			rejected := appendRulerTest(t, owner, partial, "partial",
				points.Point{Timestamp: 1, Value: 999}, points.Point{Timestamp: 2, Value: 2})
			if rejected == nil || !strings.Contains(rejected.Error(), "overrides not allowed") {
				t.Fatalf("want duplicate timestamp rejection, got %v", rejected)
			}
			now = deadline
			require(rulergen.ErrExpired, appendRulerTest(t, owner, rulerTestStamp(2, 0, 100, deadline), "activation"))
			require(nil, appendRulerTest(t, owner, first, "first", points.Point{Timestamp: 1, Value: 9}))
			require(rulergen.ErrChanged, appendRulerTest(t, owner, first, "changed", points.Point{Timestamp: 1, Value: 9}))
			if retry := appendRulerTest(t, owner, partial, "partial"); retry == nil || retry.Error() != rejected.Error() {
				t.Fatalf("partial retry = %v, want %v", retry, rejected)
			}
			journalTestSamples(t, owner, math.Float64bits(1), math.Float64bits(2))

			newEpoch := rulerTestStamp(2, 0, 100, deadline.Add(time.Second))
			require(nil, appendRulerTest(t, owner, newEpoch, "activation"))
			current := newEpoch
			current.Batch = first.Batch
			require(nil, appendRulerTest(t, owner, current, "first", points.Point{Timestamp: 1, Value: 9}))
			require(rulergen.ErrChanged, appendRulerTest(t, owner, current, "changed"))
			require(rulergen.ErrStale, appendRulerTest(t, owner, first, "first"))
			later := rulerTestStamp(2, 1, 102, deadline.Add(time.Second))
			require(nil, appendRulerTest(t, owner, later, "later", points.Point{Timestamp: 3, Value: 3}))
			require(rulergen.ErrTick, appendRulerTest(t, owner, rulerTestStamp(2, 3, 101, deadline.Add(time.Second)), "old tick"))
			if err := owner.Close(); err != nil {
				t.Fatal(err)
			}
			files, err := os.ReadDir(owner.journal)
			if err != nil {
				t.Fatal(err)
			}
			wantRecords := 4
			if mode == "retired-checkpoint" {
				wantRecords = 0
			}
			if len(files) != wantRecords {
				t.Fatalf("journal contains %d records, want %d", len(files), wantRecords)
			}
			if mode == "journal" {
				if err := os.RemoveAll(owner.checkpoints); err != nil {
					t.Fatal(err)
				}
			}

			owner = openJournalTestStore(t, cfg)
			require(rulergen.ErrStale, appendRulerTest(t, owner, first, "first"))
			require(rulergen.ErrChanged, appendRulerTest(t, owner, later, "changed"))
			require(nil, appendRulerTest(t, owner, later, "later"))
			partial.Epoch = 2
			if retry := appendRulerTest(t, owner, partial, "partial"); retry == nil || retry.Error() != rejected.Error() {
				t.Fatalf("recovered partial retry = %v, want %v", retry, rejected)
			}
			journalTestSamples(t, owner, math.Float64bits(1), math.Float64bits(2), math.Float64bits(3))
		})
	}
}

func TestRulerGenerationPreservesValidationPrecedence(t *testing.T) {
	now := time.Unix(100, 0)
	cfg := PrometheusConfig{
		Path: t.TempDir(), RulerGenerations: true, SealInterval: time.Hour,
		rulerNow: func() time.Time { return now },
	}
	owner := openJournalTestStore(t, cfg)
	stamp := rulerTestStamp(1, 1, 100, now.Add(time.Second))
	if err := appendRulerTest(t, owner, stamp, "first", points.Point{Timestamp: 1, Value: 1}); err != nil {
		t.Fatal(err)
	}
	stamp.Batch++
	name := string(prom.AppendValidatedName(nil, "one", "metric", nil))
	rows := []prom.WriteSeries{{Name: name, Data: []points.Point{{Timestamp: 1, Value: 999}, {Timestamp: 2, Value: 2}}}}
	invalid := errors.New("distributor rejected a series")
	digest := sha256.Sum256([]byte("partial"))
	rejected, err := owner.AppendPrometheusRuler(t.Context(), "one", rows, now, stamp, digest, invalid)
	if err != nil || !errors.Is(rejected, invalid) {
		t.Fatalf("partial write = %v, %v; want %v", rejected, err, invalid)
	}
	rejected, err = owner.AppendPrometheusRuler(t.Context(), "one", nil, now, stamp, digest, nil)
	if err != nil || rejected == nil || rejected.Error() != invalid.Error() {
		t.Fatalf("partial retry = %v, %v; want %v", rejected, err, invalid)
	}
	journalTestSamples(t, owner, math.Float64bits(1), math.Float64bits(2))
}

func TestRulerGenerationReceiptsPrecedeTenantLimits(t *testing.T) {
	now := time.Unix(100, 0)
	rate, burst := 1.0, 1
	limits, err := prom.NewWriteLimitPolicy(prom.WriteLimits{
		IngestionRate: &rate, IngestionBurstSize: &burst, MaxSeriesPerUser: 1,
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	cfg := PrometheusConfig{
		Path: t.TempDir(), RulerGenerations: true, Limits: limits, SealInterval: time.Hour,
		rulerNow: func() time.Time { return now },
	}
	owner := openJournalTestStore(t, cfg)
	stamp := rulerTestStamp(1, 1, 100, now.Add(time.Minute))
	write := func(metric string, stamp rulergen.Stamp, arrival time.Time, invalid error) error {
		t.Helper()
		rows := []prom.WriteSeries{{
			Name: string(prom.AppendValidatedName(nil, "one", metric, nil)),
			Data: []points.Point{{Timestamp: 1, Value: 1}},
		}}
		rejected, err := owner.AppendPrometheusRuler(t.Context(), "one", rows, arrival, stamp, sha256.Sum256([]byte(metric)), invalid)
		if err != nil {
			t.Fatal(err)
		}
		return rejected
	}
	if err := write("metric", stamp, now, nil); err != nil {
		t.Fatal(err)
	}
	if err := write("metric", stamp, now, nil); err != nil {
		t.Fatalf("retry with exhausted rate bucket: %v", err)
	}
	if err := write("other", stamp, now, nil); !errors.Is(err, rulergen.ErrChanged) {
		t.Fatalf("changed batch with exhausted rate bucket: %v", err)
	}

	stamp.Batch++
	var rateErr *prom.WriteRateError
	if err := write("other", stamp, now, nil); !errors.As(err, &rateErr) {
		t.Fatalf("fresh batch must hit the rate limit before the series limit: %v", err)
	}
	arrival := now.Add(time.Second)
	invalid := errors.New("distributor rejected a series")
	rejected := write("other", stamp, arrival, invalid)
	var seriesErr *promIngesterError
	if !errors.As(rejected, &seriesErr) || !strings.Contains(rejected.Error(), "per-user series limit of 1 exceeded") {
		t.Fatalf("ingester series limit should take precedence over distributor validation: %v", rejected)
	}
	if retry := write("other", stamp, arrival, invalid); retry == nil || retry.Error() != rejected.Error() {
		t.Fatalf("limited batch retry = %v, want %v", retry, rejected)
	}
	journalTestSamples(t, owner, math.Float64bits(1))
}

func TestRulerGenerationS3ReceiptOrdersQueuedWrites(t *testing.T) {
	objects, cfg := journalStoreTest(t)
	var now atomic.Int64
	now.Store(time.Unix(100, 0).UnixNano())
	cfg.RulerGenerations = true
	cfg.rulerNow = func() time.Time { return time.Unix(0, now.Load()) }
	owner := openJournalTestStore(t, cfg)
	deadline := cfg.rulerNow().Add(time.Second)
	old := rulerTestStamp(1, 1, 100, deadline)
	if err := appendRulerTest(t, owner, old, "old", points.Point{Timestamp: 1, Value: 1}); err != nil {
		t.Fatal(err)
	}
	started, release := make(chan struct{}), make(chan struct{})
	objects.setPut(func(_ http.ResponseWriter, r *http.Request, persist func()) {
		persist()
		close(started)
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	current := rulerTestStamp(2, 1, 101, deadline)
	activation := make(chan error, 1)
	go func() {
		activation <- appendRulerTest(t, owner, current, "current", points.Point{Timestamp: 2, Value: 2})
	}()
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("activation did not reach the receipt boundary")
	}
	delayed, expired := make(chan error, 1), make(chan error, 1)
	go func() { delayed <- appendRulerTest(t, owner, old, "old") }()
	next := rulerTestStamp(3, 1, 102, deadline)
	go func() { expired <- appendRulerTest(t, owner, next, "next") }()
	journalTestSamples(t, owner, math.Float64bits(1))
	if _, err := os.Stat(filepath.Join(owner.journal, promSequence("request", 2))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("local commit appeared before archive receipt: %v", err)
	}
	select {
	case err := <-activation:
		t.Fatalf("write acknowledged before archive receipt: %v", err)
	default:
	}
	now.Store(deadline.UnixNano())
	objects.setPut(nil)
	close(release)
	if err := <-activation; err != nil {
		t.Fatal(err)
	}
	if err := <-delayed; !errors.Is(err, rulergen.ErrStale) {
		t.Fatalf("queued old write = %v", err)
	}
	if err := <-expired; !errors.Is(err, rulergen.ErrExpired) {
		t.Fatalf("queued generation at expiry = %v", err)
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Path = t.TempDir()
	owner = openJournalTestStore(t, cfg)
	if err := appendRulerTest(t, owner, old, "old"); !errors.Is(err, rulergen.ErrStale) {
		t.Fatalf("fresh cache admitted former epoch: %v", err)
	}
	if err := appendRulerTest(t, owner, current, "current"); err != nil {
		t.Fatalf("lost ACK retry after fresh cache: %v", err)
	}
	journalTestSamples(t, owner, math.Float64bits(1), math.Float64bits(2))
}

func TestRulerGenerationAndLateSamplesRecoverFromS3Journal(t *testing.T) {
	_, cfg := journalStoreTest(t)
	now := time.Unix(100, 0)
	cfg.RulerGenerations = true
	cfg.rulerNow = func() time.Time { return now }
	cfg.OutOfOrderWindow = time.Minute
	owner := openJournalTestStore(t, cfg)
	stamp := rulerTestStamp(1, 1, 100, now.Add(time.Second))
	if err := appendRulerTest(t, owner, stamp, "first", points.Point{Timestamp: 4000, Value: 4}); err != nil {
		t.Fatal(err)
	}
	stamp.Batch++
	if err := appendRulerTest(t, owner, stamp, "late", points.Point{Timestamp: 1000, Value: 1}, points.Point{Timestamp: 2000, Value: 2}); err != nil {
		t.Fatal(err)
	}
	check := func(p *PrometheusStore) {
		t.Helper()
		req := prom.SelectRequest{Tenant: "one", Start: 1500, End: 1500,
			Matchers: []prom.Matcher{{Name: "__name__", Type: "=", Value: "metric"}}}
		rows, _, err := p.Reader().SelectSourceChunks(t.Context(), req, prom.QueryLimits{}, 0)
		if err != nil || len(rows) != 1 || len(rows[0].Chunks) != 1 {
			t.Fatalf("expected one late chunk, got %v, %v", rows, err)
		}
		chunk := rows[0].Chunks[0]
		if chunk.MinTimeMs != 1000 || chunk.MaxTimeMs != 2000 {
			t.Fatalf("late chunk covers [%d,%d], want [1000,2000]", chunk.MinTimeMs, chunk.MaxTimeMs)
		}
	}
	check(owner)
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	cfg.Path = t.TempDir()
	owner = openJournalTestStore(t, cfg)
	check(owner)
	if err := appendRulerTest(t, owner, stamp, "late"); err != nil {
		t.Fatalf("retry after recovery: %v", err)
	}
	if err := appendRulerTest(t, owner, stamp, "changed"); !errors.Is(err, rulergen.ErrChanged) {
		t.Fatalf("recovered receipt accepted changed payload: %v", err)
	}
}
