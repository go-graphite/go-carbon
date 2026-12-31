package v2daemon

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
)

const checkpointBaseKey = "prom-intake-checkpoint-v1/"
const checkpointIncrementKey = "prom-intake-checkpoint-v2/"

func appendIncrementTestBatch(t *testing.T, p *PrometheusStore, ts int64, bits uint64) {
	t.Helper()
	rejected, err := p.AppendPrometheus(t.Context(), "one", incrementTestBatch(ts, bits))
	if err := errors.Join(rejected, err); err != nil {
		t.Fatal(err)
	}
}

func incrementTestBatch(ts int64, bits uint64) []prom.WriteSeries {
	point := points.Point{Timestamp: ts, Value: math.Float64frombits(bits)}
	rows := []prom.WriteSeries{{Name: string(prom.AppendValidatedName(nil, "one", "metric", nil)), Data: []points.Point{point}}}
	for i := range 64 {
		name := string(prom.AppendValidatedName(nil, "one", fmt.Sprintf("increment_%02d", i), nil))
		rows = append(rows, prom.WriteSeries{Name: name, Data: []points.Point{point}})
	}
	return rows
}

func writeIncrementTestSeal(t *testing.T, cfg PrometheusConfig, ts int64, bits uint64) {
	t.Helper()
	p := openJournalTestStore(t, cfg)
	appendIncrementTestBatch(t, p, ts, bits)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPrometheusS3CheckpointMixedFormats(t *testing.T) {
	t.Parallel()
	objects, cfg := checkpointStoreTest(t)
	const negativeZero = 1 << 63
	const payloadNaN = 0x7ff800000000003a
	const staleNaN = 0x7ff0000000000002
	writeIncrementTestSeal(t, cfg, 1, negativeZero)
	cfg.IntakeCheckpointIncrementalWrites = true
	// Read a G61 namespace with the new reader, then publish an increment.
	original := t.TempDir()
	cfg.Path = original
	writeIncrementTestSeal(t, cfg, 2, payloadNaN)
	// A reader with V2 writes disabled still reads the increment, and
	// writes the original bytes for its own checkpoint.
	cfg.IntakeCheckpointIncrementalWrites = false
	cfg.Path = t.TempDir()
	writeIncrementTestSeal(t, cfg, 3, staleNaN)
	objects.mu.Lock()
	var base, increment, legacySuffix []byte
	for key, object := range objects.objects {
		switch {
		case strings.HasPrefix(key, checkpointBaseKey) && strings.Contains(key, "/00000000000000000001/"):
			base = object.data
		case strings.HasPrefix(key, checkpointIncrementKey) && strings.Contains(key, "/00000000000000000002/"):
			increment = object.data
		case strings.HasPrefix(key, checkpointBaseKey) && strings.Contains(key, "/00000000000000000003/"):
			legacySuffix = object.data
		}
	}
	objects.mu.Unlock()
	raw := readPromCheckpointTest(t, filepath.Join(cfg.Path, "prometheus", "checkpoints", promSequence("seal", 3), promCheckpointName))
	if len(increment) == 0 || !bytes.HasPrefix(base, []byte(promCheckpointRetirableMagic)) || !bytes.Equal(legacySuffix, raw) {
		t.Fatal("missing G61 base, incremental link, or byte-identical G61 suffix")
	}
	cfg.IntakeCheckpointIncrementalWrites = true
	writeIncrementTestSeal(t, cfg, 4, 17)
	cfg.Path = t.TempDir()
	p := openJournalTestStore(t, cfg)
	journalTestSamples(t, p, negativeZero, payloadNaN, staleNaN, 17)
}

func TestPrometheusS3CheckpointIncrementFailure(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"before-put", "during-put", "before-pointer", "after-pointer"} {
		t.Run(stage, func(t *testing.T) {
			objects, cfg := checkpointStoreTest(t)
			writeIncrementTestSeal(t, cfg, 1, 0)
			cfg.IntakeCheckpointIncrementalWrites = true
			p := openJournalTestStore(t, cfg)
			appendIncrementTestBatch(t, p, 2, 1<<63)
			setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, body []byte, persist func()) {
				increment := strings.Contains(r.URL.Path, "/"+checkpointIncrementKey)
				pointer := strings.HasSuffix(r.URL.Path, "/owner") && bytes.Contains(body, []byte(" checkpoint-v2 "))
				switch {
				case stage == "before-put" && increment, stage == "before-pointer" && pointer:
					journalObjectError(w, 403, "AccessDenied")
				case stage == "during-put" && increment:
					persist()
					journalObjectError(w, 403, "AccessDenied")
				case stage == "after-pointer" && pointer && bytes.HasPrefix(body, []byte("active ")):
					persist()
					w.Header().Del("X-Amz-Checksum-Sha256")
				default:
					persist()
				}
			})
			if err := p.Close(); (err == nil) != (stage == "after-pointer") {
				t.Fatalf("publication at %s: %v", stage, err)
			}
			setCheckpointTestHook(objects, nil)
			objects.mu.Lock()
			objects.gets = nil
			objects.mu.Unlock()
			cfg.Path = t.TempDir()
			cfg.IntakeCheckpointIncrementalWrites = false
			restored := openJournalTestStore(t, cfg)
			journalTestSamples(t, restored, 0, 1<<63)
			objects.mu.Lock()
			gets := slices.Clone(objects.gets)
			objects.mu.Unlock()
			if replayed := slices.Contains(gets, "prom-journal-v1/stream/"+promSequence("request", 2)); replayed != (stage != "after-pointer") {
				t.Fatalf("unexpected journal replay at %s: %v", stage, replayed)
			}
		})
	}
}

func TestPrometheusS3CheckpointInvalidIncrement(t *testing.T) {
	t.Parallel()
	objects, cfg := checkpointStoreTest(t)
	writeIncrementTestSeal(t, cfg, 1, 0)
	cfg.IntakeCheckpointIncrementalWrites = true
	writeIncrementTestSeal(t, cfg, 2, 1)
	writeIncrementTestSeal(t, cfg, 3, 2)
	seed := objects.snapshot()
	for _, fault := range []string{"missing-base", "missing-increment", "corrupt", "truncated", "reordered"} {
		t.Run(fault, func(t *testing.T) {
			// Checkpoints bind to the endpoint, so reuse the server and
			// replace its namespace before bootstrapping each fresh root.
			objects.mu.Lock()
			objects.objects = maps.Clone(seed)
			var base, first, last string
			for key := range objects.objects {
				switch {
				case strings.HasPrefix(key, checkpointBaseKey):
					base = key
				case strings.HasPrefix(key, checkpointIncrementKey) && strings.Contains(key, "/00000000000000000002/"):
					first = key
				case strings.HasPrefix(key, checkpointIncrementKey) && strings.Contains(key, "/00000000000000000003/"):
					last = key
				}
			}
			if base == "" || first == "" || last == "" {
				objects.mu.Unlock()
				t.Fatal("test requires a legacy base and two increments")
			}
			switch fault {
			case "missing-base":
				delete(objects.objects, base)
			case "missing-increment":
				delete(objects.objects, first)
			default:
				object := objects.objects[last]
				switch fault {
				case "corrupt":
					object.data = slices.Clone(object.data)
					object.data[len(object.data)/2] ^= 1
				case "truncated":
					object.data = object.data[:len(object.data)/2]
				case "reordered":
					object.data = objects.objects[first].data
				}
				sum := sha256.Sum256(object.data)
				object.checksum = base64.StdEncoding.EncodeToString(sum[:])
				objects.objects[last] = object
			}
			objects.mu.Unlock()

			restore := cfg
			restore.Path = t.TempDir()
			p, err := OpenPrometheusStore(t.Context(), restore)
			if p != nil {
				_ = p.Close()
			}
			if err == nil || !strings.Contains(err.Error(), "restore Prometheus S3 intake checkpoint") {
				t.Fatalf("bootstrap with %s: %v", fault, err)
			}
			if _, err := os.Stat(filepath.Join(restore.Path, "prometheus", "owner-id")); !os.IsNotExist(err) {
				t.Fatalf("failed bootstrap published an owner ID: %v", err)
			}
		})
	}
}

func TestPrometheusS3CheckpointIncrementRecoversUnrecordedGroups(t *testing.T) {
	t.Parallel()
	const ownerKey = "prom-journal-v1/stream/owner"
	for _, tc := range []struct {
		name     string
		rejected string
	}{
		{name: "journal-only-tail", rejected: "/committed-seals/"},
		{name: "increment-put-fails", rejected: "/" + checkpointIncrementKey},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objects, cfg := checkpointStoreTest(t)
			cfg.IntakeCheckpointIncrementalWrites = true
			const negativeZero = 1 << 63
			const staleNaN = 0x7ff0000000000002
			writeIncrementTestSeal(t, cfg, 1, 0)
			writeIncrementTestSeal(t, cfg, 2, negativeZero)
			p := openJournalTestStore(t, cfg)
			checkpoint := p.journalLease.CheckpointFrontier()
			if checkpoint.Journal != 2 || checkpoint.Checkpoint != 2 || checkpoint.Increment.Through != 2 {
				t.Fatalf("want a published incremental anchor through 2, got %+v", checkpoint)
			}
			objects.mu.Lock()
			claimed := objects.objects[ownerKey]
			objects.mu.Unlock()

			// Suppress the graceful release so the S3 objects retain the
			// same lower bound a crash would leave. Fail the selected PUT
			// only after the later journal groups have been acknowledged.
			rejected := make(chan struct{}, 1)
			setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
				switch {
				case strings.Contains(r.URL.Path, tc.rejected):
					select {
					case rejected <- struct{}{}:
					default:
					}
					journalObjectError(w, 403, "AccessDenied")
				case strings.HasSuffix(r.URL.Path, "/owner"):
					journalObjectError(w, 403, "AccessDenied")
				default:
					persist()
				}
			})
			appendIncrementTestBatch(t, p, 3, staleNaN)
			appendIncrementTestBatch(t, p, 4, 17)
			if err := p.Close(); err == nil {
				t.Fatal("expected blocked publication")
			}
			select {
			case <-rejected:
			default:
				t.Fatalf("publication did not attempt PUT %q", tc.rejected)
			}
			setCheckpointTestHook(objects, nil)
			objects.mu.Lock()
			persisted := objects.objects[ownerKey]
			persisted.modified = time.Now().Add(-time.Minute)
			objects.objects[ownerKey] = persisted
			objects.gets = nil
			objects.mu.Unlock()
			if !bytes.Equal(claimed.data, persisted.data) {
				t.Fatal("owner record moved past the published incremental anchor")
			}

			cfg.Path = t.TempDir()
			cfg.JournalS3.RequireExisting = true
			replacement := openJournalTestStore(t, cfg)
			journalTestSamples(t, replacement, 0, negativeZero, staleNaN, 17)
			// Open finishes replay before starting the publisher. The live
			// checkpoint can already cover the tail, so check the anchor
			// claimed and read during recovery.
			frontier := replacement.journalLease.CheckpointFrontier()
			if frontier.Journal != 4 || replacement.checkpointRemote != checkpoint.Checkpoint {
				t.Fatalf("restore did not adopt the tail over the existing anchor: claimed checkpoint %d, frontier %+v",
					replacement.checkpointRemote, frontier)
			}
			objects.mu.Lock()
			gets := slices.Clone(objects.gets)
			objects.mu.Unlock()
			anchorKey := fmt.Sprintf("%s%s/%x/%020d/%x", checkpointIncrementKey, cfg.IntakeCheckpointPrefix,
				checkpoint.Owner, checkpoint.Increment.Through, checkpoint.Increment.Digest)
			if !slices.Contains(gets, anchorKey) {
				t.Fatalf("restore did not read incremental anchor %q: %v", anchorKey, gets)
			}
			const requestPrefix = "prom-journal-v1/stream/"
			for seq := uint64(1); seq <= 4; seq++ {
				if slices.Contains(gets, requestPrefix+promSequence("request", seq)) != (seq > 2) {
					t.Fatalf("unexpected journal reads for group %d: %v", seq, gets)
				}
			}
		})
	}
}
