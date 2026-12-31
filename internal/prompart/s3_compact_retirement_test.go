package prompart

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/points"
)

type compactRetirementClient func(*http.Request) (*http.Response, error)

func (f compactRetirementClient) Do(r *http.Request) (*http.Response, error) { return f(r) }

type compactRetirementFixture struct {
	catalogFixture
	owner   v2part.PartID
	options CompactSealRetirementOptions
	changed string
	writes  atomic.Int64
	observe atomic.Bool
}

func newCompactRetirementFixture(t *testing.T, awsLists bool) *compactRetirementFixture {
	t.Helper()
	f := &compactRetirementFixture{catalogFixture: newCatalogFixture(t), owner: v2part.PartID{1}}
	client := f.config.Client.HTTPClient
	endpoint, err := url.Parse(f.config.Client.Endpoint)
	if err != nil {
		t.Fatal(err)
	}
	if awsLists {
		f.config.Client.Endpoint = ""
	}
	f.config.Client.HTTPClient = compactRetirementClient(func(r *http.Request) (*http.Response, error) {
		if f.observe.Load() && r.Method != http.MethodGet && r.Method != http.MethodHead {
			f.writes.Add(1)
		}
		if awsLists {
			if r.URL.Host != "s3.us-east-1.amazonaws.com" {
				return nil, fmt.Errorf("unexpected S3 fixture host %q", r.URL.Host)
			}
			r = r.Clone(r.Context())
			r.URL.Scheme, r.URL.Host = endpoint.Scheme, endpoint.Host
		}
		resp, err := client.Do(r)
		if err == nil && f.changed != "" && strings.TrimPrefix(r.URL.Path, "/"+testS3Bucket+"/") == f.changed &&
			(r.Method == http.MethodHead || r.Method == http.MethodGet) {
			resp.Header.Set("ETag", `"changed-etag"`)
			if r.Method == http.MethodHead && r.Header.Get("X-Amz-Checksum-Mode") == "ENABLED" {
				f.store.mu.Lock()
				digest := sha256.Sum256(f.store.objects[f.changed])
				f.store.mu.Unlock()
				resp.Header.Set("X-Amz-Checksum-Sha256", base64.StdEncoding.EncodeToString(digest[:]))
			}
		}
		return resp, err
	})
	f.writer, err = OpenS3BlockPublisher(S3BlockUploadConfig{Read: f.config}, f.local, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	dirs := make(map[uint64]string)
	var seals []FloatSeal
	var ends []uint64
	covered := uint64(5)
	spans := [][2]uint64{{1, 2}, {3, 5}, {6, 8}}
	if awsLists {
		covered = 11
		spans = append(spans, [2]uint64{9, 11}, [2]uint64{12, 14})
	}
	for _, span := range spans {
		first, last := span[0], span[1]
		dir := f.seal(t, f.owner, first, last, testTenant, points.Point{Timestamp: int64(last), Value: float64(last)})
		dirs[last] = dir
		if err := f.writer.PublishSeal(t.Context(), dir, f.owner, first, last); err != nil {
			t.Fatal(err)
		}
		if last <= covered {
			seal, err := OpenFloatSeal(t.Context(), dir, f.owner, first, last, true)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = seal.Close() })
			seals, ends = append(seals, seal), append(ends, last)
		}
	}
	archive := filepath.Join(t.TempDir(), "archive")
	view, _, err := PublishVerifiedFloatArchive(t.Context(), archive, f.owner, 1, covered, seals, ends, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := view.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.writer.publishCatalogGeneration(t.Context(), testCatalog, archive, f.owner, 1, covered, v2part.Digest{}, false, true, nil); err != nil {
		t.Fatal(err)
	}
	root, pointer, etag := f.current(t)
	catalog := committedCatalog{root: root, pointer: pointer, etag: etag}
	f.options = CompactSealRetirementOptions{
		ArchivePath: func(uint64) string { return archive },
		SealPath:    func(last uint64) string { return dirs[last] },
		Recovery:    catalog.anchor(testCatalog, f.owner),
		Held:        map[string]struct{}{},
	}
	return f
}

func (f *compactRetirementFixture) plan(t *testing.T) (CompactSealRetirementPlan, error) {
	t.Helper()
	f.observe.Store(true)
	defer f.observe.Store(false)
	plan, err := f.writer.PlanCompactSealRetirement(t.Context(), testCatalog, f.owner, f.options)
	if f.writes.Load() != 0 {
		t.Fatal("planning performed an object mutation")
	}
	return plan, err
}

func TestCompactSealRetirementCoverageAndReplan(t *testing.T) {
	f := newCompactRetirementFixture(t, true)
	// An unrelated object in a covered seal namespace must never be selected.
	slot := f.writer.sealKey(f.owner, 2)
	orphan := s3ObjectKey(slot, "data", sha256.Sum256([]byte("unreferenced")))
	f.store.mu.Lock()
	f.store.objects[orphan] = []byte("unreferenced")
	objects := maps.Clone(f.store.objects)
	f.store.lists = nil
	f.store.mu.Unlock()

	plan, err := f.plan(t)
	if err != nil || plan.Version != 1 || plan.First != 1 || plan.Last != 11 || len(plan.Candidates()) != 4 || plan.RefusedBytes != 0 {
		t.Fatalf("plan %+v: %v", plan, err)
	}
	var expectedBytes uint64
	keys := make(map[string]bool)
	for _, last := range []uint64{2, 5, 8, 11} {
		slot := f.writer.sealKey(f.owner, last)
		dataPrefix := "prom-pub-v1/" + hex.EncodeToString([]byte(slot)) + "/"
		for key, raw := range objects {
			if key == slot || strings.HasPrefix(key, dataPrefix) && key != orphan {
				keys[key] = true
				expectedBytes += uint64(len(raw))
			}
		}
	}
	for i, seal := range plan.Candidates() {
		if want := [][2]uint64{{1, 2}, {3, 5}, {6, 8}, {9, 11}}[i]; seal.First != want[0] || seal.Last != want[1] {
			t.Fatalf("wrong seal bounds: %+v", seal)
		}
		for _, object := range seal.Objects {
			raw := objects[object.Key]
			if !keys[object.Key] || object.ETag != publicationETag(raw) || object.Bytes != uint64(len(raw)) {
				t.Fatalf("unexpected object %+v", object)
			}
			delete(keys, object.Key)
		}
	}
	if len(keys) != 0 || expectedBytes != plan.CoveredBytes || plan.EligibleBytes != expectedBytes {
		t.Fatalf("coverage: missing %v, bytes %d, plan %+v", keys, expectedBytes, plan)
	}

	slotScope := slot[:strings.LastIndexByte(slot, '/')+1]
	payloadScope := fmt.Sprintf("%s%x", s3PublicationRoot, slotScope)
	f.store.mu.Lock()
	reads := slices.Clone(f.store.lists)
	f.store.mu.Unlock()
	intervalLists := make(map[string]int)
	for _, call := range reads {
		if call.after != "" {
			intervalLists[call.prefix]++
		}
	}
	if !maps.Equal(intervalLists, map[string]int{payloadScope: 1}) {
		t.Fatalf("second observation LISTs: %v", intervalLists)
	}

	f.options.Previous = &plan
	again, err := f.plan(t)
	if err != nil || !reflect.DeepEqual(plan, again) {
		t.Fatalf("replan changed: %+v: %v", again, err)
	}
	// ETags are opaque. An ETag change with identical bytes still invalidates
	// the previous plan's exact identity.
	f.changed = slot
	refused, err := f.plan(t)
	if err != nil || len(refused.Candidates()) != 0 || refused.RefusedBytes != expectedBytes || len(refused.Refused) != 1 ||
		refused.Refused[0].Key != slot || refused.Refused[0].Reason != "loose-inventory-changed" {
		t.Fatalf("changed ETag accepted: %+v: %v", refused, err)
	}
}

func TestCompactSealRetirementRefusesUnverifiedCoverage(t *testing.T) {
	for _, test := range []struct {
		name, reason string
		mutate       func(*testing.T, *compactRetirementFixture)
	}{
		{"hole in catalog", "compact-frontier", func(t *testing.T, f *compactRetirementFixture) {
			root, pointer, _ := f.current(t)
			root.Owners[0].Generations[0].First++
			raw, err := json.Marshal(root)
			if err != nil {
				t.Fatal(err)
			}
			pointer.Root = fmt.Sprintf("%x", sha256.Sum256(raw))
			f.store.mu.Lock()
			defer f.store.mu.Unlock()
			f.store.objects[catalogRoot+testCatalog+"/root/"+pointer.Root] = raw
			key := catalogRoot + testCatalog + "/current"
			f.store.objects[key], err = json.Marshal(pointer)
			if err != nil {
				t.Fatal(err)
			}
		}},
		{"unrecorded archive boundaries", "missing-archive-boundaries", func(t *testing.T, f *compactRetirementFixture) {
			path := f.options.ArchivePath(5)
			m, err := localFloatGenerationManifest(path, f.owner, 5, floatArchiveStream)
			if err != nil {
				t.Fatal(err)
			}
			m.VerifiedArchive = nil
			raw, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(path, floatManifest), append(raw, '\n'), 0600); err != nil {
				t.Fatal(err)
			}
		}},
		{"changed seal pin", "seal-pin-changed", func(t *testing.T, f *compactRetirementFixture) {
			pin := sha256.Sum256([]byte("different canonical manifest"))
			f.store.mu.Lock()
			defer f.store.mu.Unlock()
			f.store.objects[f.writer.sealKey(f.owner, 2)] = pin[:]
		}},
		{"changed catalog pin", "catalog-pin-changed", func(t *testing.T, f *compactRetirementFixture) {
			prior, err := f.plan(t)
			if err != nil || len(prior.Candidates()) == 0 {
				t.Fatalf("initial plan %+v: %v", prior, err)
			}
			f.options.Previous = &prior
			f.changed = catalogRoot + testCatalog + "/current"
		}},
		{"unexpected committed slot", "loose-frontier", func(t *testing.T, f *compactRetirementFixture) {
			f.store.mu.Lock()
			defer f.store.mu.Unlock()
			f.store.objects[f.writer.sealKey(f.owner, 3)] = f.store.objects[f.writer.sealKey(f.owner, 2)]
		}},
		{"reader", "held-reader", func(t *testing.T, f *compactRetirementFixture) {
			s := f.writer.catalogReadback()
			receipt, err := s.readCatalogState(t.Context(), testCatalog)
			if err != nil {
				t.Fatal(err)
			}
			hold := catalogHold{Kind: catalogHoldReader, Until: receipt.now.Add(time.Hour), Keys: []string{f.writer.sealKey(f.owner, 2)}}
			if err := s.installCatalogHold(t.Context(), testCatalog, f.writer.prefix, "reader-fixture", hold, receipt); err != nil {
				t.Fatal(err)
			}
		}},
		{"recovery", "held-recovery-root", func(t *testing.T, f *compactRetirementFixture) {
			f.options.Recovery = IntakeCatalogAnchor{}
		}},
		{"external recovery root", "held-external-root", func(t *testing.T, f *compactRetirementFixture) {
			f.options.Held["prom-intake-checkpoint-base-v1/checkpoint/owner/base"] = struct{}{}
		}},
		{"rollback root", "held-rollback", func(t *testing.T, f *compactRetirementFixture) {
			_, pointer, _ := f.current(t)
			key := catalogRoot + testCatalog + "/root/" + pointer.Root
			if err := f.writer.SetCatalogRetentionHold(t.Context(), testCatalog, "rollback", CatalogHoldRollback, []string{key}); err != nil {
				t.Fatal(err)
			}
		}},
		{"pending copy in another registry", "pending-copy", func(t *testing.T, f *compactRetirementFixture) {
			f.options.HoldCatalog = "copy-holds"
			keys := []string{f.writer.sealKey(f.owner, 2)}
			if err := f.writer.SetCatalogRetentionHold(t.Context(), f.options.HoldCatalog, "copy", CatalogHoldPendingCopy, keys); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newCompactRetirementFixture(t, false)
			test.mutate(t, f)
			plan, err := f.plan(t)
			if len(plan.Candidates()) != 0 || plan.EligibleBytes != 0 || len(plan.Refused) != 1 || plan.Refused[0].Reason != test.reason ||
				plan.RefusedBytes != plan.CoveredBytes {
				t.Fatalf("expected refusal %q, got %+v: %v", test.reason, plan, err)
			}
		})
	}
}
