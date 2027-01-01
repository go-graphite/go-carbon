package v2daemon

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
)

func checkpointStoreTest(t *testing.T, inProcess ...bool) (*journalObjectTestServer, PrometheusConfig) {
	t.Helper()
	objects, cfg := journalStoreTest(t, inProcess...)
	return objects, checkpointStoreTestConfig(cfg)
}

func checkpointStoreTestConfig(cfg PrometheusConfig) PrometheusConfig {
	cfg.RetireJournal = false
	cfg.IntakeCheckpointPrefix = "checkpoints"
	cfg.BlockS3 = &prompart.S3BlockUploadConfig{
		Read: prompart.S3ReadConfig{
			Client: cfg.JournalS3.Client, Bucket: cfg.JournalS3.Bucket, BlockUploadsPrefix: "blocks",
			StartupTimeout: 2 * time.Second, RequestTimeout: cfg.JournalS3.Timeout,
		},
	}
	return cfg
}

func setCheckpointTestHook(objects *journalObjectTestServer, hook func(http.ResponseWriter, *http.Request, []byte, func())) {
	objects.mu.Lock()
	defer objects.mu.Unlock()
	objects.checkpointPut = hook
}

func TestPrometheusS3CheckpointRestartBeforeFirstGroup(t *testing.T) {
	objects, cfg := checkpointStoreTest(t)
	objects.mu.Lock()
	objects.serverTime = time.Unix(1_800_000_000, 0)
	objects.mu.Unlock()
	p := openJournalTestStore(t, cfg)
	const ownerKey = "prom-journal-v1/stream/owner"
	if bucket := objects.snapshot(); len(bucket) != 1 || !bytes.HasPrefix(bucket[ownerKey].data, []byte("active ")) {
		t.Fatal("expected only the first active owner record")
	}
	crashRetirementOwner(t, objects, p)

	cfg.Path = t.TempDir()
	cfg.JournalS3.RequireExisting = true
	restarted := openJournalTestStore(t, cfg)
	if restarted.id != p.id || restarted.sequence != 0 {
		t.Fatal("restart changed the empty owner or its sequence")
	}
	journalTestSamples(t, restarted)
	const negativeZero = 1 << 63
	setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
		if r.URL.Path == "/archive/"+ownerKey {
			journalObjectError(w, 403, "AccessDenied")
			return
		}
		persist()
	})
	if err := appendJournalTestPoint(t, restarted, 1, negativeZero); !errors.Is(err, errPromJournalRetry) {
		t.Fatalf("journal receipt without the initial owner advance: %v", err)
	}
	journalTestSamples(t, restarted)

	setCheckpointTestHook(objects, nil)
	require(t, appendJournalTestPoint(t, restarted, 1, negativeZero))
	journalTestSamples(t, restarted, negativeZero)
}

func TestPrometheusS3CheckpointRejectsMissingFirstGroup(t *testing.T) {
	const prefix = "prom-journal-v1/stream/"
	for _, laterGroup := range []bool{false, true} {
		name := "recorded-first-group"
		if laterGroup {
			name = "later-group-with-empty-owner-frontier"
		}
		t.Run(name, func(t *testing.T) {
			objects, cfg := checkpointStoreTest(t)
			objects.mu.Lock()
			objects.serverTime = time.Unix(1_800_000_000, 0)
			objects.mu.Unlock()
			p := openJournalTestStore(t, cfg)
			initial := objects.snapshot()[prefix+"owner"]
			require(t, appendJournalTestPoint(t, p, 1, 0))
			if laterGroup {
				require(t, appendJournalTestPoint(t, p, 2, 1<<63))
			}
			bucket := objects.snapshot()
			require(t, p.Close())
			delete(bucket, prefix+promSequence("request", 1))
			want := "missing archived Prometheus journal group"
			if laterGroup {
				bucket[prefix+"owner"] = initial
				want = "missing Prometheus S3 journal group before end of stream"
			}
			objects.mu.Lock()
			objects.objects = bucket
			objects.mu.Unlock()
			objects.advanceRetentionTime(31 * time.Second)

			cfg.Path = t.TempDir()
			cfg.JournalS3.RequireExisting = true
			restarted, err := OpenPrometheusStore(t.Context(), cfg)
			if restarted != nil {
				_ = restarted.Close()
			}
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("want %q, got %v", want, err)
			}
		})
	}
}

func TestPrometheusS3CheckpointCommitBoundaries(t *testing.T) {
	t.Parallel()
	const stale = 0x7ff0000000000002
	const negativeZero = 1 << 63
	const payloadNaN = 0x7ff800000000003a
	for _, boundary := range []string{"before-seal", "before-checkpoint", "after-checkpoint-object", "after-checkpoint-commit"} {
		t.Run(boundary, func(t *testing.T) {
			objects, cfg := checkpointStoreTest(t)
			p := openJournalTestStore(t, cfg)
			if err := appendJournalTestPoint(t, p, 1, stale); err != nil {
				t.Fatal(err)
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			incarnation := p.id
			p = openJournalTestStore(t, cfg)
			if err := appendJournalTestPoint(t, p, 2, negativeZero); err != nil {
				t.Fatal(err)
			}
			journalTestSamples(t, p, stale, negativeZero)
			setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, body []byte, persist func()) {
				seal := strings.Contains(r.URL.Path, "/committed-seals/")
				checkpoint := strings.Contains(r.URL.Path, "/prom-intake-checkpoint-v1/")
				commit := strings.HasSuffix(r.URL.Path, "/owner") && bytes.Contains(body, []byte(" 2 2 "))
				switch {
				case boundary == "before-seal" && seal, boundary == "before-checkpoint" && checkpoint,
					boundary == "after-checkpoint-object" && commit:
					journalObjectError(w, 403, "AccessDenied")
				case boundary == "after-checkpoint-commit" && commit:
					persist()
					w.Header().Del("X-Amz-Checksum-Sha256")
				default:
					persist()
				}
			})
			err := p.Close()
			if (err == nil) != (boundary == "after-checkpoint-commit") {
				t.Fatalf("unexpected publication result at %s: %v", boundary, err)
			}
			setCheckpointTestHook(objects, nil)
			objects.mu.Lock()
			objects.gets = nil
			objects.mu.Unlock()

			cfg.Path = t.TempDir()
			p = openJournalTestStore(t, cfg)
			journalTestSamples(t, p, stale, negativeZero)
			if p.id != incarnation {
				t.Fatal("fresh cache changed the remote owner incarnation")
			}
			objects.mu.Lock()
			gets := slices.Clone(objects.gets)
			objects.mu.Unlock()
			if slices.Contains(gets, "prom-journal-v1/stream/"+promSequence("request", 1)) {
				t.Fatal("bootstrap downloaded a checkpointed journal group")
			}
			replayed := slices.Contains(gets, "prom-journal-v1/stream/"+promSequence("request", 2))
			if replayed != (boundary != "after-checkpoint-commit") {
				t.Fatalf("unexpected tail replay at %s: %v", boundary, replayed)
			}
			if err := appendJournalTestPoint(t, p, 3, payloadNaN); err != nil {
				t.Fatal(err)
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}

			cfg.Path = t.TempDir()
			p = openJournalTestStore(t, cfg)
			journalTestSamples(t, p, stale, negativeZero, payloadNaN)
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPrometheusS3CheckpointRejectsInvalidFrontier(t *testing.T) {
	t.Parallel()
	objects, cfg := checkpointStoreTest(t)
	p := openJournalTestStore(t, cfg)
	if err := appendJournalTestPoint(t, p, 1, 0); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p = openJournalTestStore(t, cfg)
	for ts := int64(2); ts <= 3; ts++ {
		if err := appendJournalTestPoint(t, p, ts, uint64(ts)); err != nil {
			t.Fatal(err)
		}
	}
	setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, body []byte, persist func()) {
		if strings.Contains(r.URL.Path, "/committed-seals/") {
			journalObjectError(w, 403, "AccessDenied")
			return
		}
		persist()
	})
	if err := p.Close(); err == nil {
		t.Fatal("expected blocked second seal publication")
	}
	setCheckpointTestHook(objects, nil)
	seed := objects.snapshot()
	for _, fault := range []string{"missing-checkpoint", "corrupt-checkpoint", "truncated-checkpoint", "missing-first-tail", "missing-final-tail", "corrupt-final-tail"} {
		t.Run(fault, func(t *testing.T) {
			objects.mu.Lock()
			objects.objects = maps.Clone(seed)
			for key, object := range objects.objects {
				switch {
				case strings.HasSuffix(fault, "checkpoint") && strings.HasPrefix(key, "prom-intake-checkpoint-v1/"):
					if fault == "missing-checkpoint" {
						delete(objects.objects, key)
						continue
					}
					if fault == "corrupt-checkpoint" {
						object.data = slices.Clone(object.data)
						object.data[len(object.data)/2] ^= 0x40
					} else {
						object.data = object.data[:len(object.data)/2]
					}
				case fault == "missing-first-tail" && strings.HasSuffix(key, promSequence("request", 2)),
					fault == "missing-final-tail" && strings.HasSuffix(key, promSequence("request", 3)):
					delete(objects.objects, key)
					continue
				case fault == "corrupt-final-tail" && strings.HasSuffix(key, promSequence("request", 3)):
					object.data = slices.Clone(object.data)
					object.data[len(object.data)/2] ^= 0x40
				default:
					continue
				}
				// The S3 checksum can describe the damaged representation.
				// The pinned checkpoint SHA and journal frame still have to match.
				sum := sha256.Sum256(object.data)
				object.checksum = base64.StdEncoding.EncodeToString(sum[:])
				objects.objects[key] = object
			}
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
				t.Fatalf("failed bootstrap published a local owner ID: %v", err)
			}
		})
	}
}

func TestPrometheusS3CheckpointDisabled(t *testing.T) {
	objects, cfg := checkpointStoreTest(t)
	cfg.IntakeCheckpointPrefix = ""
	cfg.JournalS3, cfg.BlockS3 = nil, nil
	p := openJournalTestStore(t, cfg)
	if err := appendJournalTestPoint(t, p, 1, 1<<63); err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	raw := readPromCheckpointTest(t, filepath.Join(p.checkpointDir(1), promCheckpointName))
	if !bytes.HasPrefix(raw, []byte(promCheckpointMagic)) || len(objects.objects) != 0 || len(objects.gets) != 0 {
		t.Fatal("disabled S3 checkpoint changed local checkpoint format or accessed S3")
	}
}

func TestPrometheusS3CheckpointRetainsLateChunkAcrossJournalTail(t *testing.T) {
	objects, cfg := checkpointStoreTest(t)
	cfg.OutOfOrderWindow = time.Minute
	p := openJournalTestStore(t, cfg)
	appendAt := func(ts int64) {
		t.Helper()
		if err := appendJournalTestPoint(t, p, ts, uint64(ts)); err != nil {
			t.Fatal(err)
		}
	}
	appendAt(4000)
	appendAt(1000)
	appendAt(2000)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p = openJournalTestStore(t, cfg)
	appendAt(500)
	appendAt(750)
	check := func(p *PrometheusStore) []byte {
		t.Helper()
		req := prom.SelectRequest{Tenant: "one", Start: 1250, End: 1250,
			Matchers: []prom.Matcher{{Name: "__name__", Type: "=", Value: "metric"}}}
		rows, _, err := p.Reader().SelectSourceChunks(t.Context(), req, prom.QueryLimits{}, 0)
		if err != nil || len(rows) != 1 || len(rows[0].Chunks) != 1 {
			t.Fatalf("expected one late chunk, got %v, %v", rows, err)
		}
		chunk := rows[0].Chunks[0]
		if chunk.MinTimeMs != 500 || chunk.MaxTimeMs != 2000 {
			t.Fatalf("late chunk covers [%d,%d], want [500,2000]", chunk.MinTimeMs, chunk.MaxTimeMs)
		}
		return chunk.Data
	}
	want := check(p)
	setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
		if strings.Contains(r.URL.Path, "/committed-seals/") {
			journalObjectError(w, 403, "AccessDenied")
			return
		}
		persist()
	})
	if err := p.Close(); err == nil {
		t.Fatal("expected blocked tail seal publication")
	}
	setCheckpointTestHook(objects, nil)

	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	if got := check(p); !bytes.Equal(got, want) {
		t.Fatal("recovered late chunk payload differs")
	}
}

func TestPrometheusS3CheckpointRecoversUnrecordedGroups(t *testing.T) {
	t.Parallel()
	const ownerKey = "prom-journal-v1/stream/owner"
	for _, tc := range []struct {
		name      string
		keepSeal  bool
		dropGroup bool
	}{
		{name: "journal-only"},
		{name: "published-seal", keepSeal: true},
		{name: "interior-gap", dropGroup: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objects, cfg := checkpointStoreTest(t)
			cfg.RetireJournal = true
			p := openJournalTestStore(t, cfg)
			const stale = 0x7ff0000000000002
			if err := appendJournalTestPoint(t, p, 1, stale); err != nil {
				t.Fatal(err)
			}
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}
			if files, err := os.ReadDir(p.journal); err != nil || len(files) != 0 {
				t.Fatalf("checkpoint did not retire the local group: %v, %v", files, err)
			}

			p = openJournalTestStore(t, cfg)
			objects.mu.Lock()
			claimed := objects.objects[ownerKey]
			objects.mu.Unlock()

			// Leave exactly the durable objects a crashed process could
			// leave. Block every owner rewrite, including cleanup's release.
			setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
				if strings.HasSuffix(r.URL.Path, "/owner") ||
					!tc.keepSeal && strings.Contains(r.URL.Path, "/committed-seals/") {
					journalObjectError(w, 403, "AccessDenied")
					return
				}
				persist()
			})
			want := []uint64{stale, 1 << 63, 0x7ff800000000003a, 4, 5, 6, 7, 8}
			for i, bits := range want[1:] {
				if err := appendJournalTestPoint(t, p, int64(i+2), bits); err != nil {
					t.Fatalf("group %d needed an owner rewrite: %v", i+2, err)
				}
			}
			if err := p.Close(); err == nil {
				t.Fatal("expected blocked owner rewrite")
			}
			setCheckpointTestHook(objects, nil)

			objects.mu.Lock()
			persisted := objects.objects[ownerKey]
			persisted.modified = time.Now().Add(-time.Minute)
			objects.objects[ownerKey] = persisted
			objects.gets = nil
			if tc.dropGroup {
				delete(objects.objects, "prom-journal-v1/stream/"+promSequence("request", 4))
			}
			objects.mu.Unlock()
			if !bytes.Equal(claimed.data, persisted.data) {
				t.Fatal("ACK path advanced the owner record")
			}

			cfg.Path = t.TempDir()
			cfg.JournalS3.RequireExisting = true
			if tc.dropGroup {
				replacement, err := OpenPrometheusStore(t.Context(), cfg)
				if replacement != nil {
					_ = replacement.Close()
				}
				if err == nil || !strings.Contains(err.Error(), "before end of stream") {
					t.Fatalf("restore accepted an interior gap beyond the recorded frontier: %v", err)
				}
				return
			}
			replacement := openJournalTestStore(t, cfg)
			journalTestSamples(t, replacement, want...)
			if replacement.id != p.id {
				t.Fatal("restore changed the owner incarnation")
			}
			objects.mu.Lock()
			skippedPrefix := !slices.Contains(objects.gets, "prom-journal-v1/stream/"+promSequence("request", 1))
			objects.mu.Unlock()
			if !skippedPrefix {
				t.Fatal("restore fetched a checkpointed journal group")
			}
			if err := appendJournalTestPoint(t, replacement, 9, 9); err != nil {
				t.Fatal(err)
			}
			if err := replacement.Close(); err != nil {
				t.Fatal(err)
			}
			cfg.Path = t.TempDir()
			journalTestSamples(t, openJournalTestStore(t, cfg), append(want, 9)...)
		})
	}
}

func TestPrometheusS3CheckpointRejectsGroupCollision(t *testing.T) {
	objects, cfg := checkpointStoreTest(t)
	p := openJournalTestStore(t, cfg)
	frame := []byte("different journal group")
	sum := sha256.Sum256(frame)
	key := "prom-journal-v1/stream/" + promSequence("request", 1)
	objects.mu.Lock()
	objects.objects[key] = journalObject{data: frame, checksum: base64.StdEncoding.EncodeToString(sum[:])}
	objects.mu.Unlock()
	if err := appendJournalTestPoint(t, p, 1, 0); !errors.Is(err, prompart.ErrIntakeJournalConflict) {
		t.Fatalf("different group at the same sequence: %v", err)
	}
	journalTestSamples(t, p)
	if frontier := p.journalLease.CheckpointFrontier(); frontier.Journal != 0 {
		t.Fatalf("conflicting group advanced frontier: %+v", frontier)
	}
}
