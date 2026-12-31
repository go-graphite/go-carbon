package v2daemon

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/rulergen"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	promreceiver "github.com/go-graphite/go-carbon/receiver/prometheus"
	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/prompb"
)

const fullTestOwner = "prom-journal-v1/stream/owner"

func TestPrometheusS3FullCheckpointSuffix(t *testing.T) {
	t.Parallel()
	now := time.Now().Truncate(time.Millisecond)
	type restoreResult struct {
		samples []string
		aux     [][]byte
		replies []string
		ruler   []string
	}
	var legacy restoreResult
	for _, boot := range []string{"legacy", "cold", "stale"} {
		t.Run(boot, func(t *testing.T) {
			objects, cfg := checkpointStoreTest(t)
			cfg.RetireJournal = true
			cfg.RulerGenerations = true
			cfg.rulerNow = func() time.Time { return now }
			cfg.OutOfOrderWindow = time.Second
			cfg.MaxExemplars = 2
			var err error
			cfg.Limits, err = prom.NewWriteLimitPolicy(prom.WriteLimits{MaxSeriesPerUser: 2}, "")
			require(t, err)
			if boot != "legacy" {
				cfg.RemoteRetention = prompart.S3RetentionObserve
			}
			const stale = 0x7ff0000000000002
			const negativeZero = 1 << 63
			const payloadNaN = 0x7ff800000000003a
			var label = prom.Label{Name: "source", Value: "test"}
			histName := string(prom.AppendValidatedName(nil, "one", "hist", []prom.Label{label}))
			auxLabels := []publicprom.Label{{Name: "__name__", Value: "hist"}, {Name: label.Name, Value: label.Value}}
			h := &histogramwire.Histogram{Timestamp: 1100, Int: &histogram.Histogram{
				Count: 1, Sum: math.Float64frombits(negativeZero),
				PositiveSpans: []histogram.Span{{Length: 1}}, PositiveBuckets: []int64{1},
			}}
			stamp := rulerTestStamp(1, 0, 100, now.Add(time.Minute))
			p := openJournalTestStore(t, cfg)
			require(t, appendRulerTest(t, p, stamp, "receipt", points.Point{Timestamp: 1000, Value: math.Float64frombits(stale)}))
			require(t, p.Close())
			stalePath := cfg.Path

			cfg.Path = t.TempDir()
			p = openJournalTestStore(t, cfg)
			aux := publicprom.AuxiliaryBatch{
				Metadata: []publicprom.MetricMetadata{{Type: 3, MetricFamilyName: "hist", Help: "test counts"}},
				Series: []publicprom.ExemplarSeries{{Labels: auxLabels, Exemplars: []publicprom.Exemplar{
					{Value: 1, Timestamp: 1000}, {Value: 2, Timestamp: 1050}, {Value: 3, Timestamp: 1100},
				}}},
			}
			rejected, err := p.AppendPrometheusTyped(t.Context(), "one", []prom.WriteSeries{
				{Name: histName, Samples: []prom.SelectSample{{Timestamp: 1100, Histogram: h}}},
			}, aux, now)
			require(t, errors.Join(rejected, err))
			require(t, appendJournalTestPoint(t, p, 2000, negativeZero))
			require(t, appendJournalTestPoint(t, p, 1500, 7)) // Creates a persistent late-series census entry.
			require(t, p.Close())

			cfg.IntakeCheckpointIncrementalWrites = true
			p = openJournalTestStore(t, cfg)
			floor := p.journalLease.CheckpointFrontier().Checkpoint
			if floor != 4 {
				t.Fatalf("test needs a completed prefix through 4, got %d", floor)
			}
			require(t, p.publishFullCheckpoint(t.Context(), 0))
			if got := p.journalLease.CheckpointFrontier().Base.Through; got != 0 {
				t.Fatal("snapshot activated without catalog coverage")
			}
			require(t, p.publishFullCheckpoint(t.Context(), floor))
			wantBase := floor
			if boot == "legacy" {
				wantBase = 0
			}
			if got := p.journalLease.CheckpointFrontier().Base.Through; got != wantBase {
				t.Fatalf("base = %d, want %d", got, wantBase)
			}
			name := string(prom.AppendValidatedName(nil, "one", "metric", nil))
			deltaAux := publicprom.AuxiliaryBatch{Metadata: []publicprom.MetricMetadata{
				{Type: 1, MetricFamilyName: "metric", Help: strings.Repeat("sealed suffix ", 64)},
			}}
			rejected, err = p.AppendPrometheusTyped(t.Context(), "one", []prom.WriteSeries{
				{Name: name, Data: []points.Point{{Timestamp: 2200, Value: math.Float64frombits(payloadNaN)}}},
			}, deltaAux, now)
			require(t, errors.Join(rejected, err))
			require(t, p.Close()) // P advances beyond F, leaving a checkpoint suffix.

			p = openJournalTestStore(t, cfg)
			frontier := p.journalLease.CheckpointFrontier()
			if frontier.Checkpoint != 5 || frontier.Journal != 5 ||
				frontier.Increment.Through != 5 || frontier.Base.Through != wantBase {
				t.Fatalf("test needs an incremental checkpoint beyond the base: %+v", frontier)
			}
			setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
				if strings.HasSuffix(r.URL.Path, "/owner") || strings.Contains(r.URL.Path, "/committed-seals/") {
					journalObjectError(w, 403, "AccessDenied")
					return
				}
				persist()
			})
			require(t, appendJournalTestPoint(t, p, 2300, 13))
			if err := p.Close(); err == nil {
				t.Fatal("test requires a journal receipt above the recorded owner frontier")
			}
			setCheckpointTestHook(objects, nil)
			objects.mu.Lock()
			owner := objects.objects[fullTestOwner]
			owner.modified = time.Now().Add(-time.Minute)
			objects.objects[fullTestOwner] = owner
			hidden := make(map[string]bool)
			for key := range objects.objects {
				if fullTestPriorKey(key, floor) {
					hidden[key] = true
					if boot != "legacy" {
						delete(objects.objects, key)
					}
				}
			}
			objects.gets = nil
			objects.mu.Unlock()
			if len(hidden) != 6 {
				t.Fatalf("expected 4 prior journal groups and 2 links, got %v", hidden)
			}

			cfg.Path = t.TempDir()
			if boot == "stale" {
				cfg.Path = stalePath
			}
			// A v3 root remains readable with retention switched off.
			cfg.RemoteRetention = prompart.S3RetentionOff
			p = openJournalTestStore(t, cfg)
			frontier = p.journalLease.CheckpointFrontier()
			if frontier.Checkpoint != 5 || frontier.Journal != 6 || frontier.Base.Through != wantBase {
				t.Fatalf("restore lost the durable journal tail: %+v", frontier)
			}
			objects.mu.Lock()
			gets := slices.Clone(objects.gets)
			objects.mu.Unlock()
			for _, key := range gets {
				if boot != "legacy" && fullTestPriorKey(key, floor) {
					t.Fatalf("restored from pre-base proof %q", key)
				}
			}
			if !slices.Contains(gets, "prom-journal-v1/stream/"+promSequence("request", 5)) && boot != "legacy" ||
				!slices.Contains(gets, "prom-journal-v1/stream/"+promSequence("request", 6)) {
				t.Fatalf("restore did not verify both surviving journal frontiers: %v", gets)
			}

			var result restoreResult
			req := prom.SelectRequest{Tenant: "one", Start: 0, End: 4000,
				Matchers: []prom.Matcher{{Name: "__name__", Type: "=~", Value: "metric|hist"}}}
			rows, err := p.Reader().Select(t.Context(), req)
			require(t, err)
			for _, row := range rows {
				for _, sample := range row.Samples {
					var histogram []byte
					if sample.Histogram != nil {
						histogram, err = sample.Histogram.Marshal()
						require(t, err)
					}
					result.samples = append(result.samples, fmt.Sprintf("%s %d %d %016x %x",
						row.Labels, sample.Timestamp, sample.StartTimestamp, math.Float64bits(sample.Value), histogram))
				}
			}
			if len(result.samples) != 6 {
				t.Fatalf("want 6 typed samples including one late point, got %v", result.samples)
			}
			read := publicprom.AuxiliaryRequest{Tenant: "one", Metric: "hist", Limit: -1, Start: 0, End: 4000,
				Matchers: [][]publicprom.Matcher{{{Name: "__name__", Type: "=", Value: "hist"}}}}
			for _, metadata := range []bool{true, false} {
				got, err := p.ReadPromAuxiliary(t.Context(), read, metadata)
				require(t, err)
				result.aux = append(result.aux, publicprom.AppendAuxiliary(nil, got))
			}
			if len(result.aux[0]) == 0 || !bytes.Equal(result.aux[1], publicprom.AppendAuxiliary(nil, publicprom.AuxiliaryBatch{
				Series: []publicprom.ExemplarSeries{{Labels: auxLabels, Exemplars: aux.Series[0].Exemplars[1:]}},
			})) {
				t.Fatal("checkpoint lost metadata or the exemplar ring")
			}
			require(t, appendRulerTest(t, p, stamp, "receipt"))
			if err := appendRulerTest(t, p, stamp, "changed"); !errors.Is(err, rulergen.ErrChanged) {
				t.Fatalf("checkpoint lost ruler receipt: %v", err)
			} else {
				result.ruler = append(result.ruler, err.Error())
			}
			for _, sum := range []float64{h.Int.Sum, 1} {
				histogram := *h
				histogram.Int = h.Int.Copy()
				histogram.Int.Sum = sum
				reject, err := p.AppendPrometheusTyped(t.Context(), "one", []prom.WriteSeries{
					{Name: histName, Samples: []prom.SelectSample{{Timestamp: histogram.Timestamp, Histogram: &histogram}}},
				}, publicprom.AuxiliaryBatch{}, now)
				require(t, err)
				if sum == h.Int.Sum {
					require(t, reject)
				} else if reject == nil || !strings.Contains(reject.Error(), "overrides not allowed") {
					t.Fatalf("restored native histogram did not protect the duplicate timestamp: %v", reject)
				}
			}
			result.replies = fullCheckpointWriteDecisions(t, p)
			if boot == "legacy" {
				legacy = result
			} else if !reflect.DeepEqual(result, legacy) {
				t.Fatalf("restored state or admission replies differ:\n got %+v\nwant %+v", result, legacy)
			}
			require(t, p.Close())
			if boot != "legacy" {
				for _, last := range []uint64{1, floor} {
					require(t, os.RemoveAll(p.checkpointDir(last)))
				}
				report, err := VerifyPrometheusCheckpoint(t.Context(), cfg.Path)
				require(t, err)
				if report.Through != p.sequence || report.Seals < 4 || report.TailJournalGroups != 0 {
					t.Fatalf("offline verifier did not use the installed base: %+v", report)
				}
			}
		})
	}
}

func fullCheckpointWriteDecisions(t *testing.T, p *PrometheusStore) []string {
	t.Helper()
	r, err := promreceiver.New(promreceiver.Options{Listen: "127.0.0.1:0"}, p)
	require(t, err)
	defer r.Stop()
	var replies []string
	for _, decision := range []struct {
		name      string
		timestamp int64
		value     float64
		body      string
	}{
		{name: "metric", timestamp: 2300, value: math.Float64frombits(13)},
		{name: "metric", timestamp: 2300, value: 1, body: "overrides not allowed"},
		{name: "metric", timestamp: 2100, value: 1},
		{name: "metric", timestamp: 1, value: 1, body: "err-mimir-sample-timestamp-too-old"},
		{name: "new", timestamp: 2400, value: 1, body: "per-user series limit of 2 exceeded"},
	} {
		write := prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{
			Labels:  []prompb.Label{{Name: "__name__", Value: decision.name}},
			Samples: []prompb.Sample{{Timestamp: decision.timestamp, Value: decision.value}},
		}}}
		raw, err := write.Marshal()
		require(t, err)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
		req.Header.Set("X-Scope-OrgID", "one")
		req.Header.Set("Content-Encoding", "snappy")
		req.Header.Set("Content-Type", "application/x-protobuf")
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if decision.body == "" && w.Code != http.StatusOK ||
			decision.body != "" && (w.Code < 400 || !strings.Contains(w.Body.String(), decision.body)) {
			t.Fatalf("write %+v: %d %q", decision, w.Code, w.Body.String())
		}
		replies = append(replies, fmt.Sprintf("%d %s", w.Code, w.Body.String()))
	}
	return replies
}

func fullTestPriorKey(key string, floor uint64) bool {
	parts := strings.Split(key, "/")
	switch {
	case len(parts) == 3 && parts[0] == "prom-journal-v1" && strings.HasPrefix(parts[2], "request-"):
		last, err := strconv.ParseUint(strings.TrimPrefix(parts[2], "request-"), 10, 64)
		return err == nil && last <= floor
	case len(parts) == 5 && (parts[0] == "prom-intake-checkpoint-v1" || parts[0] == "prom-intake-checkpoint-v2"):
		last, err := strconv.ParseUint(parts[3], 10, 64)
		return err == nil && last <= floor
	}
	return false
}

func TestPrometheusS3FullCheckpointCAS(t *testing.T) {
	t.Parallel()
	for _, outcome := range []string{"fenced", "ambiguous", "normal"} {
		t.Run(outcome, func(t *testing.T) {
			objects, cfg := checkpointStoreTest(t)
			cfg.RemoteRetention = prompart.S3RetentionObserve
			cfg.IntakeCheckpointIncrementalWrites = true
			writeIncrementTestSeal(t, cfg, 1, 1)
			writeIncrementTestSeal(t, cfg, 2, 2)
			p := openJournalTestStore(t, cfg)
			before := p.journalLease.CheckpointFrontier()
			if before.Journal != 2 || before.Checkpoint != 2 || before.Increment.Through != 2 {
				t.Fatalf("expected legacy incremental root: %+v", before)
			}
			owner := objects.snapshot()[fullTestOwner]
			appended := make(chan error, 1)
			setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, body []byte, persist func()) {
				switch {
				case strings.Contains(r.URL.Path, "/prom-intake-checkpoint-base-v1/"):
					// The receipt lands while the immutable full base is being
					// staged and before its serialized owner CAS.
					name := string(prom.AppendValidatedName(nil, "one", "metric", nil))
					reject, err := p.AppendPrometheus(r.Context(), "one", []prom.WriteSeries{
						{Name: name, Data: []points.Point{{Timestamp: 3, Value: 3}}},
					})
					appended <- errors.Join(reject, err)
					persist()
				case strings.HasSuffix(r.URL.Path, "/owner") && bytes.Contains(body, []byte("checkpoint-v3")):
					if current := objects.snapshot()[fullTestOwner]; current.etag != owner.etag {
						journalObjectError(w, 400, "InvalidRequest")
						return
					}
					if outcome == "fenced" {
						journalObjectError(w, 412, "PreconditionFailed")
						return
					}
					persist()
					if outcome == "ambiguous" {
						w.Header().Del("X-Amz-Checksum-Sha256")
					}
				default:
					persist()
				}
			})
			err := p.publishFullCheckpoint(t.Context(), 2)
			setCheckpointTestHook(objects, nil)
			select {
			case appendErr := <-appended:
				require(t, appendErr)
			default:
				t.Fatal("base staging was not attempted")
			}
			after := p.journalLease.CheckpointFrontier()
			if after.Journal != 3 || after.Checkpoint != 2 || after.Digest != before.Digest {
				t.Fatalf("rebase changed the journal or ordinary checkpoint: %+v", after)
			}
			if outcome == "fenced" {
				if !errors.Is(err, prompart.ErrIntakeFenced) || after.Base != before.Base ||
					after.Increment != before.Increment || objects.snapshot()[fullTestOwner].etag != owner.etag {
					t.Fatalf("fenced rebase changed a root: %+v, %v", after, err)
				}
				return
			}
			require(t, err)
			body := objects.snapshot()[fullTestOwner].data
			if after.Base.Through != 2 || after.Base.Link != before.Digest || after.Increment.Through != 0 ||
				!strings.Contains(string(body), " 3 2 ") {
				t.Fatalf("CAS lost the verified tail or kept the previous compression anchor: %+v %s", after, body)
			}
			if err := p.journalLease.CommitCheckpointBase(t.Context(), before, after.Base); !errors.Is(err, prompart.ErrIntakeJournalConflict) {
				t.Fatalf("stale expected root was accepted: %v", err)
			}
			require(t, p.Close())
		})
	}
}

func TestPrometheusS3FullCheckpointRejectsBrokenAnchors(t *testing.T) {
	objects, cfg := checkpointStoreTest(t)
	cfg.RemoteRetention = prompart.S3RetentionObserve
	writeIncrementTestSeal(t, cfg, 1, 1)
	p := openJournalTestStore(t, cfg)
	require(t, p.publishFullCheckpoint(t.Context(), 1))
	require(t, appendJournalTestPoint(t, p, 2, 2))
	require(t, p.Close())
	seed := objects.snapshot()

	for _, fault := range []string{"missing-base", "corrupt-base", "foreign-scope", "foreign-owner", "bad-link", "missing-seal", "missing-suffix-group", "bad-owner-floor"} {
		t.Run(fault, func(t *testing.T) {
			bucket := maps.Clone(seed)
			owner := strings.Fields(string(bucket[fullTestOwner].data))
			for key, object := range seed {
				switch {
				case fault == "missing-seal" && strings.Contains(key, "/committed-seals/") && strings.HasSuffix(key, "/00000000000000000001"),
					fault == "missing-suffix-group" && strings.HasSuffix(key, promSequence("request", 2)):
					delete(bucket, key)
				case strings.HasPrefix(key, "prom-intake-checkpoint-base-v1/"):
					body := slices.Clone(object.data)
					switch fault {
					case "missing-base":
						delete(bucket, key)
					case "corrupt-base":
						body[len(body)-1] ^= 1
						bucket[key] = fullTestObject(body)
					case "foreign-scope", "foreign-owner", "bad-link":
						offset := len(promFullCheckpointMagic)
						if fault == "foreign-owner" {
							offset += sha256.Size
						}
						if fault == "bad-link" {
							offset = len(promFullCheckpointMagic) + sha256.Size + len(p.id) + 8
						}
						body[offset] ^= 1
						checksum := sha256.Sum256(body[:len(body)-sha256.Size])
						copy(body[len(body)-sha256.Size:], checksum[:])
						sum := sha256.Sum256(body)
						old := owner[len(owner)-1]
						owner[len(owner)-1] = hex.EncodeToString(sum[:])
						if fault == "bad-link" {
							owner[len(owner)-2] = hex.EncodeToString(body[offset : offset+sha256.Size])
						}
						delete(bucket, key)
						bucket[strings.TrimSuffix(key, old)+owner[len(owner)-1]] = fullTestObject(body)
					}
				}
			}
			if fault == "bad-owner-floor" {
				owner[len(owner)-3] = "3"
			}
			bucket[fullTestOwner] = fullTestObject([]byte(strings.Join(owner, " ")))
			objects.mu.Lock()
			objects.objects = bucket
			objects.gets = nil
			objects.mu.Unlock()
			restore := cfg
			restore.Path = t.TempDir()
			fresh, err := OpenPrometheusStore(t.Context(), restore)
			if fresh != nil {
				_ = fresh.Close()
			}
			if err == nil {
				t.Fatalf("owner became ready with %s", fault)
			}
			if _, err := os.Stat(filepath.Join(restore.Path, "prometheus", "owner-id")); !os.IsNotExist(err) {
				t.Fatalf("failed bootstrap published an owner ID: %v", err)
			}
		})
	}
}

func fullTestObject(raw []byte) journalObject {
	sum := sha256.Sum256(raw)
	return journalObject{data: raw, checksum: base64.StdEncoding.EncodeToString(sum[:]),
		etag: "\"" + hex.EncodeToString(sum[:]) + "\"", modified: time.Now()}
}

func TestPrometheusS3FullCheckpointReplacesPreviousBase(t *testing.T) {
	t.Parallel()
	objects, cfg := checkpointStoreTest(t)
	cfg.RemoteRetention = prompart.S3RetentionObserve
	cfg.IntakeCheckpointIncrementalWrites = true
	writeIncrementTestSeal(t, cfg, 1, 1)
	writeIncrementTestSeal(t, cfg, 2, 2)

	rebase := func(through uint64) {
		t.Helper()
		p := openJournalTestStore(t, cfg)
		require(t, p.publishFullCheckpoint(t.Context(), through))
		if f := p.journalLease.CheckpointFrontier(); f.Base.Through != through || f.Increment.Through != 0 {
			t.Fatalf("rebase did not move the base and reset compression: %+v", f)
		}
		require(t, p.Close())
	}
	hide := func(through uint64, hideBase bool) {
		objects.mu.Lock()
		defer objects.mu.Unlock()
		for key := range objects.objects {
			if fullTestPriorKey(key, through) ||
				hideBase && strings.HasPrefix(key, "prom-intake-checkpoint-base-v1/") &&
					strings.Contains(key, "/00000000000000000002/") {
				delete(objects.objects, key)
			}
		}
	}

	rebase(2)
	hide(2, false)
	cfg.Path = t.TempDir()
	writeIncrementTestSeal(t, cfg, 3, 3)
	rebase(3)
	hide(3, true)
	cfg.Path = t.TempDir()
	fresh := openJournalTestStore(t, cfg)
	f := fresh.journalLease.CheckpointFrontier()
	if f.Base.Through != 3 || f.Checkpoint != 3 || f.Journal != 3 {
		t.Fatalf("new base depended on retired evidence: %+v", f)
	}
	require(t, fresh.Close())
}

func TestPrometheusS3FullCheckpointStaleArchive(t *testing.T) {
	t.Parallel()
	objects, cfg := checkpointStoreTest(t)
	cfg.RemoteRetention = prompart.S3RetentionObserve
	cfg.Archive = &PrometheusArchivePolicy{Interval: time.Hour}
	writeIncrementTestSeal(t, cfg, 1, 1)
	writeIncrementTestSeal(t, cfg, 2, 2)
	cache := openJournalTestStore(t, cfg)
	require(t, cache.Close())

	inputs := make([]prompart.FloatSeal, 0, 2)
	for last := uint64(1); last <= 2; last++ {
		dir := filepath.Join(cache.parts, promSequence("seal", last))
		seal, err := prompart.OpenFloatSeal(t.Context(), dir, cache.id, last, last, false)
		require(t, err)
		inputs = append(inputs, seal)
	}
	output := filepath.Join(cache.archive.dir, promSequence("archive", 2))
	archive, committed, err := prompart.PublishFloatArchive(t.Context(), output, cache.id, 1, 2, inputs, false, nil)
	for _, input := range inputs {
		require(t, input.Close())
	}
	require(t, err)
	require(t, archive.Close())
	if !committed {
		t.Fatal("fixture did not commit the archive")
	}
	for last := uint64(1); last <= 2; last++ {
		dir := filepath.Join(cache.parts, promSequence("seal", last))
		require(t, prompart.RetireFloatSeal(dir, cache.checkpointDir(last), cache.id, last, last))
	}

	stalePath := cfg.Path
	cfg.Path = t.TempDir()
	writeIncrementTestSeal(t, cfg, 3, 3)
	p := openJournalTestStore(t, cfg)
	require(t, p.publishFullCheckpoint(t.Context(), 3))
	require(t, p.Close())
	objects.mu.Lock()
	for key := range objects.objects {
		if fullTestPriorKey(key, 3) {
			delete(objects.objects, key)
		}
	}
	objects.mu.Unlock()

	cfg.Path = stalePath
	// A stopped proof rebuild can leave a partial seal beside the archive.
	proof := filepath.Join(cache.archive.dir, ".compact-proof-123")
	require(t, os.MkdirAll(filepath.Join(proof, promSequence("seal", 1)), 0700))
	p = openJournalTestStore(t, cfg)
	journalTestSamples(t, p, 1, 2, 3)
	if _, err := os.Stat(proof); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("recovery kept compact proof staging: %v", err)
	}
	require(t, p.Close())
}
