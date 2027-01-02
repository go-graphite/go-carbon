package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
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

	"github.com/go-graphite/go-carbon/internal/s3store"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
)

func auditCompactClosure(ctx context.Context, after, through uint64) context.Context {
	audit := compactClosureAudit{intervals: [2]compactOrdinalInterval{{after, through}}}
	return context.WithValue(ctx, compactClosureAuditKey{}, audit)
}

// spec: An unchanged compact closure receipt checks 16 object identities with 0 body GETs.
func TestPerfCompactClosureReceipts(t *testing.T) {
	testCompactClosureReceipts(t, 4, true)
}

func TestCompactClosureReceipts(t *testing.T) {
	testCompactClosureReceipts(t, 33, false)
}

func testCompactClosureReceipts(t *testing.T, delta uint64, requestBudgetOnly bool) {
	t.Helper()
	f := newCatalogFixture(t, requestBudgetOnly)
	owner := v2part.PartID{1}
	binding := v2part.Digest{2}
	name := hex.EncodeToString(owner[:])
	publish := func(g uint64) { publishCompactReceiptGeneration(t, t.Context(), f, owner, g) }
	for i := uint64(1); i < delta; i++ {
		publish(i)
	}
	root, pointer, etag := f.current(t)
	before := committedCatalog{root: root, pointer: pointer, etag: etag}
	source := f.writer.catalogReadback()
	verified, err := source.verifyCompactClosure(t.Context(), testCatalog, before, owner, binding, false, compactClosureInputs{}, nil, floatVerifyBodies)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "receipt")
	if err := writeCompactClosureReceipt(path, verified); err != nil {
		t.Fatal(err)
	}
	var cache compactClosureCache
	cache.load(path, binding, false)
	verified = cache.latest.Load()
	if verified == nil || verified.Root != pointer.Root || readCompactClosureReceipt(path, binding, true) != nil ||
		readCompactClosureReceipt(path, v2part.Digest{3}, false) != nil {
		t.Fatal("restart did not recover exactly the endpoint's receipt")
	}

	publish(delta)
	root, pointer, etag = f.current(t)
	after := committedCatalog{root: root, pointer: pointer, etag: etag}

	var gets, heads, readBytes atomic.Int64
	// A cancelled verification can leave handlers running after its workers
	// join. Count responses on the client so those handlers cannot affect
	// the next verification's counters.
	clientWithStore := f.config.Client.HTTPClient
	f.config.Client.HTTPClient = sealTestHTTP(func(r *http.Request) (*http.Response, error) {
		resp, err := clientWithStore.Do(r)
		if err == nil && resp.StatusCode == http.StatusOK && strings.HasPrefix(r.URL.Path, "/"+testS3Bucket+"/"+s3PublicationRoot) {
			switch r.Method {
			case http.MethodHead:
				heads.Add(1)
			case http.MethodGet:
				gets.Add(1)
				readBytes.Add(resp.ContentLength)
			}
		}
		return resp, err
	})
	source.client, err = s3store.NewClient(f.config.Client)
	if err != nil {
		t.Fatal(err)
	}
	var checksum atomic.Bool
	type checksumHeader struct{ key, sum, kind string }
	var checksumOverride atomic.Pointer[checksumHeader]
	checksum.Store(true)
	f.store.mu.Lock()
	f.store.read = func(w http.ResponseWriter, r *http.Request, key string, raw []byte) {
		if r.Method != http.MethodHead || !strings.HasPrefix(key, s3PublicationRoot) ||
			!checksum.Load() || r.Header.Get("X-Amz-Checksum-Mode") != "ENABLED" {
			return
		}
		sum := sha256.Sum256(raw)
		w.Header().Set("X-Amz-Checksum-Sha256", base64.StdEncoding.EncodeToString(sum[:]))
		w.Header().Set("X-Amz-Checksum-Type", "FULL_OBJECT")
		if override := checksumOverride.Load(); override != nil && key == override.key {
			w.Header().Set("X-Amz-Checksum-Sha256", override.sum)
			w.Header().Set("X-Amz-Checksum-Type", override.kind)
		}
	}
	f.store.mu.Unlock()

	legacyKeys := make(map[string]struct{})
	if err := source.verifyCatalogClosure(t.Context(), testCatalog, after, owner, legacyKeys); err != nil {
		t.Fatal(err)
	}
	// The legacy copy inventory rereads each manifest for sidecars.
	t.Logf("full copy inventory: GET=%d HEAD=%d bytes=%d", gets.Load(), heads.Load(), readBytes.Load())
	if gets.Swap(0) != int64(5*delta) || heads.Swap(0) != 0 || readBytes.Swap(0) == 0 {
		t.Fatal("full walk did not cover all retained generations")
	}
	cachedKeys := make(map[string]struct{})
	next, err := source.verifyCompactClosure(t.Context(), testCatalog, after, owner, binding, false, compactClosureInputs{previous: verified}, cachedKeys, floatVerifyBodies)
	if err != nil || !maps.Equal(cachedKeys, legacyKeys) {
		t.Fatalf("receipt changed the verified copy inventory: %v", err)
	}
	t.Logf("retained receipt and one new generation: GET=%d HEAD=%d bytes=%d", gets.Load(), heads.Load(), readBytes.Load())
	if gets.Swap(0) != 4 || heads.Swap(0) != int64(4*(delta-1)) || readBytes.Swap(0) == 0 {
		t.Fatal("expected only the new manifest, descriptor, index and data to be read")
	}
	if _, err := source.verifyCompactClosure(t.Context(), testCatalog, after, owner, binding, false, compactClosureInputs{previous: next}, nil, floatVerifyBodies); err != nil {
		t.Fatal(err)
	}
	t.Logf("unchanged receipt: GET=%d HEAD=%d bytes=%d", gets.Load(), heads.Load(), readBytes.Load())
	if gets.Swap(0) != 0 || heads.Swap(0) != int64(4*delta) || readBytes.Swap(0) != 0 {
		t.Fatal("unchanged root should only check stored object identities")
	}
	if requestBudgetOnly {
		return
	}

	floor := before.root
	coldInput := compactClosureInputs{floor: floor}
	coldKeys := make(map[string]struct{})
	cold, err := source.verifyCompactClosure(t.Context(), testCatalog, after, owner, binding, false, coldInput, coldKeys, floatVerifyBodies)
	if err != nil || !maps.Equal(coldKeys, legacyKeys) {
		t.Fatalf("receipt loss changed the verified copy inventory: %v", err)
	}
	t.Logf("cold floor and one new generation: GET=%d HEAD=%d bytes=%d", gets.Load(), heads.Load(), readBytes.Load())
	if gets.Swap(0) != int64(2*(delta-1)+4) || heads.Swap(0) != int64(2*(delta-1)) || readBytes.Swap(0) == 0 ||
		cold.Archive[0].Bodies || !cold.Archive[delta-1].Bodies {
		t.Fatal("expected inventory GETs plus HEADs for retained parts, and full validation for the new generation")
	}
	coldInput.previous = cold
	if _, err := source.verifyCompactClosure(t.Context(), testCatalog, after, owner, binding, false, coldInput, nil, floatVerifyBodies); err != nil {
		t.Fatal(err)
	}
	if gets.Swap(0) != 0 || heads.Swap(0) != int64(4*delta) || readBytes.Swap(0) != 0 {
		t.Fatal("a receipt rebuilt from the floor should support a warm check")
	}

	for _, which := range []struct {
		name  string
		i     int
		prior *compactClosureReceipt
	}{{"retained", 0, next}, {"new", int(delta - 1), verified}} {
		t.Run(which.name, func(t *testing.T) {
			g := root.Owners[0].Generations[which.i]
			key := next.Archive[which.i].key(catalogShard(testCatalog, name, g), 3) // Index.
			f.store.mu.Lock()
			good := f.store.objects[key]
			f.store.mu.Unlock()
			bad := bytes.Clone(good)
			bad[len(bad)-1] ^= 1
			for _, fault := range []struct {
				name string
				body []byte
				err  error
			}{{"missing", nil, ErrS3Incomplete}, {"resized", good[:len(good)-1], ErrS3Corrupt}, {"reuploaded", bad, ErrS3Corrupt}} {
				t.Run(fault.name, func(t *testing.T) {
					f.store.mu.Lock()
					if fault.body == nil {
						delete(f.store.objects, key)
					} else {
						f.store.objects[key] = fault.body
					}
					f.store.mu.Unlock()
					t.Cleanup(func() {
						f.store.mu.Lock()
						f.store.objects[key] = good
						f.store.mu.Unlock()
					})
					fullErr := source.verifyCatalogClosure(t.Context(), testCatalog, after, owner, nil)
					_, err := source.verifyCompactClosure(t.Context(), testCatalog, after, owner, binding, false, compactClosureInputs{previous: which.prior}, nil, floatVerifyBodies)
					_, coldErr := source.verifyCompactClosure(t.Context(), testCatalog, after, owner, binding, false, compactClosureInputs{floor: floor}, nil, floatVerifyBodies)
					if !errors.Is(fullErr, fault.err) || !errors.Is(err, fault.err) || !errors.Is(coldErr, fault.err) {
						t.Fatalf("full walk: %v, warm: %v, cold: %v, want %v", fullErr, err, coldErr, fault.err)
					}
				})
			}
			for _, header := range []struct{ name, sum, kind string }{
				{"absent", "", ""},
				{"composite", strings.Repeat("x", 43) + "=-2", "COMPOSITE"},
				{"malformed", strings.Repeat("!", 44), "FULL_OBJECT"},
			} {
				t.Run(header.name, func(t *testing.T) {
					checksumOverride.Store(&checksumHeader{key, header.sum, header.kind})
					defer checksumOverride.Store(nil)
					input := compactClosureInputs{floor: floor}
					gets.Store(0)
					_, err := source.verifyCompactClosure(t.Context(), testCatalog, after, owner, binding, false, input, nil, floatVerifyBodies)
					want := int64(2*(delta-1) + 4)
					if which.i == 0 {
						want++
					}
					if err != nil || gets.Load() != want {
						t.Fatalf("GETs with unusable checksum = %d, want %d: %v", gets.Load(), want, err)
					}
					f.store.mu.Lock()
					f.store.objects[key] = bad
					f.store.mu.Unlock()
					t.Cleanup(func() {
						f.store.mu.Lock()
						f.store.objects[key] = good
						f.store.mu.Unlock()
					})
					if _, err := source.verifyCompactClosure(t.Context(), testCatalog, after, owner, binding, false, input, nil, floatVerifyBodies); !errors.Is(err, ErrS3Corrupt) {
						t.Fatalf("unusable checksum hid a replacement body: %v", err)
					}
				})
			}
		})
	}

	// No comparable checksum requires a body. The previous receipt cannot
	// hide a same-length replacement on that endpoint.
	g := root.Owners[0].Generations[0]
	key := next.Archive[0].key(catalogShard(testCatalog, name, g), 2)
	f.store.mu.Lock()
	good := f.store.objects[key]
	bad := bytes.Clone(good)
	bad[len(bad)-1] ^= 1
	f.store.objects[key] = bad
	f.store.mu.Unlock()
	checksum.Store(false)
	if _, err := source.verifyCompactClosure(t.Context(), testCatalog, after, owner, binding, false, compactClosureInputs{previous: next}, nil, floatVerifyBodies); !errors.Is(err, ErrS3Corrupt) {
		t.Fatalf("same-length replacement with no checksum: %v", err)
	}

	// A stale endpoint checksum can hide body damage in a retained object.
	// The same generation must fail if it belongs to a deletion proof.
	sum := sha256.Sum256(good)
	checksumOverride.Store(&checksumHeader{key, base64.StdEncoding.EncodeToString(sum[:]), "FULL_OBJECT"})
	checksum.Store(true)
	input := compactClosureInputs{previous: next}
	if _, err := source.verifyCompactClosure(auditCompactClosure(t.Context(), 2*(delta-1), 2*delta),
		testCatalog, after, owner, binding, false, input, nil, floatVerifyBodies); err != nil {
		t.Fatalf("scope audit read an older retained body: %v", err)
	}
	if _, err := source.verifyCompactClosure(t.Context(),
		testCatalog, after, owner, binding, false, compactClosureInputs{floor: floor}, nil, floatVerifyBodies); err != nil {
		t.Fatalf("retained checksum verification did not trust the endpoint metadata: %v", err)
	}
	if _, err := source.verifyCompactClosure(auditCompactClosure(t.Context(), 0, 2),
		testCatalog, after, owner, binding, false, coldInput, nil, floatVerifyBodies); !errors.Is(err, ErrS3Corrupt) {
		t.Fatalf("cohort audit accepted a corrupted body with a stale checksum: %v", err)
	}
	checksumOverride.Store(nil)
	f.store.mu.Lock()
	f.store.objects[key] = good
	f.store.mu.Unlock()

	changed := after
	changed.root.Owners = append([]catalogOwner(nil), root.Owners...)
	changed.root.Owners[0].Generations = append([]catalogGeneration(nil), root.Owners[0].Generations...)
	g = changed.root.Owners[0].Generations[0]
	g.Tenants = append([]catalogTenant(nil), g.Tenants...)
	g.Tenants[0].MaxMS++
	changed.root.Owners[0].Generations[0] = g
	_, pin, err := catalogRootBytes(changed.root)
	if err != nil {
		t.Fatal(err)
	}
	changed.pointer.Root = hex.EncodeToString(pin[:])
	if _, err := source.verifyCompactClosure(t.Context(), testCatalog, changed, owner, binding, false, compactClosureInputs{previous: next}, nil, floatVerifyBodies); !errors.Is(err, ErrS3Corrupt) {
		t.Fatalf("receipt reused despite changed catalog bounds: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 1
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if readCompactClosureReceipt(path, binding, false) != nil {
		t.Fatal("damaged receipt accepted")
	}

	t.Run("destructive", func(t *testing.T) {
		cfg := f.config
		endpoint, err := url.Parse(cfg.Client.Endpoint)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Client.Endpoint = ""
		cfg.Client.HTTPClient = compactRetirementClient(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host != "s3.us-east-1.amazonaws.com" {
				return nil, ErrS3CatalogCoverage
			}
			r = r.Clone(r.Context())
			r.URL.Scheme, r.URL.Host = endpoint.Scheme, endpoint.Host
			return f.config.Client.HTTPClient.Do(r)
		})
		publisher, err := OpenS3BlockPublisher(S3BlockUploadConfig{Read: cfg}, f.local, ReaderOptions{})
		if err != nil {
			t.Fatal(err)
		}
		source := publisher.catalogReadback()
		receipt := catalogStateReceipt{state: managedCatalogState{Floor: before.pointer, Compact: &compactProofRegistry{Owner: owner}}}
		// These separated ranges each slice through a two-ordinal generation.
		intervals := [2]compactOrdinalInterval{{1, 2}, {2 * (delta - 1), 2*delta - 1}}
		prove := func(c committedCatalog, receipt catalogStateReceipt, prior *compactClosureReceipt) (*compactClosureReceipt, int64, int64) {
			t.Helper()
			audit := compactClosureAudit{intervals: intervals, primary: compactCoverageScope(c, receipt)}
			ctx, err := bindCompactCoverage(context.WithValue(t.Context(), compactClosureAuditKey{}, audit), c, receipt, false)
			if err != nil {
				t.Fatal(err)
			}
			gets.Store(0)
			readBytes.Store(0)
			r, err := source.verifyCompactClosure(ctx, testCatalog, c, owner, binding, false,
				compactClosureInputs{previous: prior, floor: c.root}, nil, floatVerifyBodies)
			if err != nil {
				t.Fatal(err)
			}
			return r, gets.Load(), readBytes.Load()
		}
		gets.Store(0)
		readBytes.Store(0)
		if _, err := source.verifyCompactClosure(auditCompactClosure(t.Context(), 0, 2*delta), testCatalog, after, owner, binding, false,
			compactClosureInputs{previous: next}, nil, floatVerifyBodies); err != nil {
			t.Fatal(err)
		}
		fullBytes := readBytes.Load()
		proved, n, scopedBytes := prove(after, receipt, next)
		if n != 8 || scopedBytes <= 0 || scopedBytes >= fullBytes || proved.Archive[1].Coverage != nil {
			t.Fatalf("scoped proof GETs=%d bytes=%d full=%d", n, scopedBytes, fullBytes)
		}
		cache.store(proved)
		var restarted compactClosureCache
		restarted.load(path, binding, false)
		restored := restarted.latest.Load()
		if restored == nil || restored.Archive[0].Coverage == nil || restored.Archive[delta-1].Coverage == nil {
			t.Fatal("destructive receipt did not survive restart")
		}
		if _, n, b := prove(after, receipt, restored); n != 0 || b != 0 {
			t.Fatalf("unchanged receipt GETs=%d bytes=%d", n, b)
		}
		uncached := context.WithValue(t.Context(), compactClosureAuditKey{}, compactClosureAudit{intervals: intervals})
		if _, err := source.verifyCompactClosure(uncached, testCatalog, after, owner, binding, false,
			compactClosureInputs{previous: restored}, nil, floatVerifyBodies); err != nil {
			t.Fatal(err)
		}
		if readBytes.Load() != scopedBytes {
			t.Fatalf("forced-fresh proof read %d B, want %d", readBytes.Load(), scopedBytes)
		}
		withHold := receipt
		withHold.state.Holds = map[string]catalogHold{"hold": {Kind: CatalogHoldStatic, Keys: []string{key}}}
		if _, n, _ := prove(after, withHold, restored); n != 8 {
			t.Fatalf("changed hold GETs=%d", n)
		}

		publish(delta + 1)
		newRoot, newPointer, newETag := f.current(t)
		advanced := committedCatalog{root: newRoot, pointer: newPointer, etag: newETag}
		if _, n, _ := prove(advanced, receipt, restored); n != 10 {
			t.Fatalf("changed root GETs=%d, want 8 audited + 2 new metadata", n)
		}
		f.store.mu.Lock()
		f.store.opaqueETags = map[string]string{key: `"replaced-identity"`}
		f.store.mu.Unlock()
		if _, n, _ := prove(after, receipt, restored); n != 4 {
			t.Fatalf("changed raw identity GETs=%d", n)
		}
		f.store.mu.Lock()
		f.store.opaqueETags = nil
		f.store.mu.Unlock()

		r := IntakeReclaimer{managedExpiry: &compactProofReclaimer{publisher: publisher, prefix: testCatalog, binding: binding}}
		g := advanced.root.Owners[0].Generations[0]
		gets.Store(0)
		readBytes.Store(0)
		original, err := source.captureExpiryGeneration(t.Context(), testCatalog, name, g, &r)
		if err != nil {
			t.Fatal(err)
		}
		expiryBytes := readBytes.Swap(0)
		fromProof, err := r.captureProvedExpiryGeneration(t.Context(), restored, advanced, receipt, g, false)
		sortKeys := func(keys []intakeDeleteKey) {
			slices.SortFunc(keys, func(a, b intakeDeleteKey) int { return strings.Compare(a.Key, b.Key) })
		}
		sortKeys(original.keys)
		sortKeys(fromProof.keys)
		if err != nil || expiryBytes <= 0 || readBytes.Load() != 0 || !reflect.DeepEqual(original, fromProof) {
			t.Fatalf("expiry receipt changed capture: original=%+v receipt=%+v bytes=%d: %v", original, fromProof, readBytes.Load(), err)
		}
		t.Logf("whole history %d B, forced-fresh union proof %d B, restart proof 0 B, expiry capture %d -> 0 B", fullBytes, scopedBytes, expiryBytes)
	})
}

func publishCompactReceiptGeneration(t *testing.T, ctx context.Context, f catalogFixture, owner v2part.PartID, g uint64) {
	t.Helper()
	archive := compactReceiptArchive(t, f, owner, g)
	if err := f.writer.publishCatalogGeneration(ctx, testCatalog, archive, owner, 2*g-1, 2*g, v2part.Digest{}, false, true, nil); err != nil {
		t.Fatal(err)
	}
}

func compactReceiptArchive(t *testing.T, f catalogFixture, owner v2part.PartID, g uint64) string {
	t.Helper()
	first, last := 2*g-1, 2*g
	seals := make([]FloatSeal, 0, 2)
	for _, i := range []uint64{first, last} {
		dir := f.seal(t, owner, i, i, testTenant, points.Point{Timestamp: int64(g)*(24*time.Hour).Milliseconds() + int64(i), Value: float64(i)})
		seal, err := OpenFloatSeal(t.Context(), dir, owner, i, i, false)
		if err != nil {
			t.Fatal(err)
		}
		seals = append(seals, seal)
	}
	archive := filepath.Join(t.TempDir(), "archive")
	view, _, err := PublishVerifiedFloatArchive(t.Context(), archive, owner, first, last, seals, []uint64{first, last}, false, nil)
	if err := errors.Join(err, seals[0].Close(), seals[1].Close(), view.Close()); err != nil {
		t.Fatal(err)
	}
	return archive
}
