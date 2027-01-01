package prompart

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
)

const testCatalog = "compact-test"

type catalogFixture struct {
	store  *publicationS3
	config S3ReadConfig
	writer *S3BlockPublisher
	local  *Reader
}

func newCatalogFixture(t testing.TB, inProcess ...bool) catalogFixture {
	t.Helper()
	store := &publicationS3{}
	config := store.endpoint(t, inProcess...)
	local := NewFloatReader(ReaderOptions{})
	t.Cleanup(func() { _ = local.Close() })
	writer, err := OpenS3BlockPublisher(S3BlockUploadConfig{Read: config}, local, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return catalogFixture{store, config, writer, local}
}

func (f catalogFixture) seal(t testing.TB, owner v2part.PartID, first, last uint64, tenant string, data ...points.Point) string {
	t.Helper()
	head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{
		tenant: {{Name: string(prom.AppendValidatedName(nil, tenant, "metric", nil)), Data: data}},
	})
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "seal")
	seal, err := PublishFloatSeal(t.Context(), dir, owner, first, last, f.local.WithFloatSealLabelBounds(head), true)
	if err != nil {
		t.Fatal(err)
	}
	if err := seal.Close(); err != nil {
		t.Fatal(err)
	}
	return dir
}

func (f catalogFixture) publish(t testing.TB, owner v2part.PartID, first, last uint64, tenant string, data ...points.Point) {
	t.Helper()
	dir := f.seal(t, owner, first, last, tenant, data...)
	if err := f.writer.PublishSeal(t.Context(), dir, owner, first, last); err != nil {
		t.Fatal(err)
	}
}

func (f catalogFixture) advance(t *testing.T, owner v2part.PartID, last uint64) {
	t.Helper()
	if through, err := f.writer.publishCatalogSeals(t.Context(), testCatalog, owner, last, nil); err != nil || through != last {
		t.Fatalf("catalog through %d, want %d: %v", through, last, err)
	}
}

func (f catalogFixture) current(t *testing.T) (queryCatalog, catalogPointer, string) {
	t.Helper()
	pointer, etag, _, err := readCatalogPointer(t.Context(), f.writer.source, testCatalog)
	if err != nil {
		t.Fatal(err)
	}
	root, err := f.writer.source.readCatalog(t.Context(), testCatalog, pointer)
	if err != nil {
		t.Fatal(err)
	}
	return root, pointer, etag
}

func openCatalogTestReader(t testing.TB, config S3ReadConfig) *Reader {
	t.Helper()
	reader, err := OpenS3Reader(t.Context(), config, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	return reader
}

type catalogReply struct {
	Wire        []byte
	Chunks      []byte
	Labels      []string
	SelectErr   string
	DiscoverErr string
	ChunksErr   string
}

func catalogReplies(t *testing.T, r *Reader, requests []prom.SelectRequest) []catalogReply {
	t.Helper()
	var replies []catalogReply
	for _, req := range requests {
		for _, limits := range []prom.QueryLimits{{}, {MaxFetchedChunks: 1}, {MaxFetchedSeries: 1}} {
			var reply catalogReply
			rows, err := r.SelectWithLimits(t.Context(), req, limits)
			if err != nil {
				reply.SelectErr = err.Error()
			} else {
				var buf bytes.Buffer
				if err := prom.WriteSelectResponse(t.Context(), &buf, rows); err != nil {
					t.Fatal(err)
				}
				reply.Wire = buf.Bytes()
			}
			req.Label = "__name__"
			reply.Labels, err = r.DiscoverLabels(t.Context(), req, limits)
			if err != nil {
				reply.DiscoverErr = err.Error()
			}
			chunks, _, err := r.SelectSourceChunks(t.Context(), req, limits, 0)
			if err != nil {
				reply.ChunksErr = err.Error()
			} else if chunks != nil {
				var buf bytes.Buffer
				if err := prom.WriteSelectChunkEncoding(t.Context(), &buf, chunks); err != nil {
					t.Fatal(err)
				}
				reply.Chunks = buf.Bytes()
			}
			replies = append(replies, reply)
		}
	}
	return replies
}

func assertCatalogReplies(t *testing.T, r *Reader, requests []prom.SelectRequest, want []catalogReply) {
	t.Helper()
	got := catalogReplies(t, r, requests)
	for i, reply := range got {
		if !reflect.DeepEqual(reply, want[i]) {
			t.Fatalf("reply %d differs: got %+v, want %+v", i, reply, want[i])
		}
	}
}

func TestS3CatalogReplacesCoveredSeals(t *testing.T) {
	t.Parallel()
	f := newCatalogFixture(t)
	owner, other := v2part.PartID{1}, v2part.PartID{2}
	f.publish(t, owner, 1, 2, testTenant, points.Point{Timestamp: 10, Value: 1}, points.Point{Timestamp: 11, Value: 2})
	f.publish(t, owner, 3, 5, testTenant, points.Point{Timestamp: 11, Value: 3}, points.Point{Timestamp: 13, Value: 4})
	f.publish(t, owner, 6, 8, testTenant, points.Point{Timestamp: 14, Value: 5})
	f.publish(t, other, 1, 4, "other", points.Point{Timestamp: 11, Value: 9})
	nativeLegacy := openCatalogTestReader(t, f.config)

	inventory := runBatchFixture(t, importFixture(t), 1, DefaultPartBytes).Inventory
	imported := readBatchFixture(t, inventory)
	if err := f.writer.publishUpload(t.Context(), inventory, imported); err != nil {
		t.Fatal(err)
	}
	requests := []prom.SelectRequest{
		{Tenant: testTenant, Start: 10, End: 14},
		{Tenant: testTenant, Start: 11, End: 11, KeepSourceSeries: true},
		{Tenant: testTenant, Start: 12, End: 12, LabelsOnly: true},
		{Tenant: "other", Start: 10, End: 14},
		{Tenant: imported.Tenant, Start: imported.SourceBounds.MinTime, End: imported.SourceBounds.MaxTime},
	}
	f.store.mu.Lock()
	f.store.lists, f.store.gets = nil, nil
	f.store.mu.Unlock()
	legacy := openCatalogTestReader(t, f.config)
	want := catalogReplies(t, legacy, requests)
	covered := slices.Clone(requests[:2])
	covered[0].End = 13
	for i := range covered {
		covered[i].Matchers = []prom.Matcher{{Name: "__name__", Value: "metric", Type: "="}}
	}
	wantCovered := catalogReplies(t, nativeLegacy, covered)
	f.store.mu.Lock()
	legacyLists, legacyGets := slices.Clone(f.store.lists), slices.Clone(f.store.gets)
	f.store.lists, f.store.gets = nil, nil
	f.store.mu.Unlock()
	cfg := f.config
	cfg.CatalogPrefix = testCatalog
	withoutPointer := openCatalogTestReader(t, cfg)
	assertCatalogReplies(t, withoutPointer, requests, want)
	f.store.mu.Lock()
	start := len(f.store.puts)
	fallbackLists, fallbackGets := slices.Clone(f.store.lists), slices.Clone(f.store.gets)
	f.store.mu.Unlock()
	if len(legacyGets) != 0 || len(legacyLists) != 2 || len(fallbackLists) != len(legacyLists) ||
		!slices.Contains(fallbackLists, legacyLists[0]) || !slices.Contains(fallbackLists, legacyLists[1]) ||
		!slices.Equal(fallbackGets, []string{catalogStateKey(testCatalog), catalogRoot + testCatalog + "/current", catalogStateKey(testCatalog)}) {
		t.Fatalf("unexpected discovery without a pointer: off=%v/%v opted-in=%v/%v", legacyLists, legacyGets, fallbackLists, fallbackGets)
	}

	f.advance(t, owner, 5)
	root, _, _ := f.current(t)
	spans := root.Owners[0].Generations
	if len(spans) != 2 || spans[0].First != 1 || spans[0].Last != 2 || spans[1].First != 3 ||
		spans[1].Last != 5 || spans[1].Precedence != 5 || root.Owners[0].LooseAfter != 5 ||
		!slices.Equal(spans[1].Tenants, []catalogTenant{{Tenant: testTenant, MinMS: 11, MaxMS: 13}}) {
		t.Fatalf("wrong catalog coverage: %+v", root)
	}
	f.store.mu.Lock()
	puts := slices.Clone(f.store.puts[start:])
	f.store.lists = nil
	f.store.gets = nil
	f.store.mu.Unlock()
	if len(puts) != 12 || !strings.Contains(puts[2], "/descriptor/") || !strings.Contains(puts[5], "/descriptor/") ||
		!strings.Contains(puts[6], "/manifest/") || !strings.Contains(puts[7], "/manifest/") ||
		puts[8] != catalogStateKey(testCatalog) || !strings.Contains(puts[9], "/root/") ||
		!strings.HasSuffix(puts[10], "/current") || puts[11] != catalogStateKey(testCatalog) {
		t.Fatalf("unexpected publication order: %v", puts)
	}

	// The enabled and disabled readers return the same wire body, label
	// discovery and limit errors with every covered source object still present.
	assertCatalogReplies(t, openCatalogTestReader(t, cfg), requests, want)
	prefix := sealCommitRoot + cfg.BlockUploadsPrefix + "/"
	identity := hex.EncodeToString(owner[:])
	for _, last := range []uint64{2, 5} {
		slot := f.writer.sealKey(owner, last)
		payloads := "prom-pub-v1/" + hex.EncodeToString([]byte(slot)) + "/"
		f.store.mu.Lock()
		delete(f.store.objects, slot)
		for key := range f.store.objects {
			if strings.HasPrefix(key, payloads) {
				delete(f.store.objects, key)
			}
		}
		f.store.mu.Unlock()
	}
	present := openCatalogTestReader(t, cfg)
	assertCatalogReplies(t, present, requests, want)
	f.store.mu.Lock()
	lists := slices.Clone(f.store.lists)
	f.store.mu.Unlock()
	for _, list := range lists {
		if strings.HasPrefix(list.prefix, sealCommitRoot) && list != (publicationList{prefix: prefix, delimiter: "/"}) &&
			list != (publicationList{prefix: prefix + identity + "/", after: f.writer.sealKey(owner, 5)}) &&
			list != (publicationList{prefix: prefix + hex.EncodeToString(other[:]) + "/", after: f.writer.sealKey(other, 0)}) {
			t.Fatalf("managed reader listed outside the loose scope: %+v", list)
		}
	}
	if !slices.Contains(lists, publicationList{prefix: prefix + identity + "/", after: f.writer.sealKey(owner, 5)}) {
		t.Fatal("loose discovery did not seek to the catalog boundary")
	}

	// A destination only needs the catalog and its readable closure.
	var destination publicationS3
	copyConfig := destination.endpoint(t)
	copyConfig.BlockUploadsPrefix, copyConfig.CatalogPrefix = "", testCatalog
	f.store.mu.Lock()
	for _, key := range puts {
		if key == catalogStateKey(testCatalog) {
			continue // The destination owns its independent retirement state.
		}
		destination.objects[key] = bytes.Clone(f.store.objects[key])
	}
	f.store.mu.Unlock()
	assertCatalogReplies(t, openCatalogTestReader(t, copyConfig), covered, wantCovered)
}

func TestS3CatalogRefusesPartialAndCorruptClosure(t *testing.T) {
	t.Parallel()
	f := newCatalogFixture(t)
	owner := v2part.PartID{1}
	f.publish(t, owner, 1, 1, testTenant, points.Point{Timestamp: 10, Value: 1})
	f.publish(t, owner, 2, 2, testTenant, points.Point{Timestamp: 11, Value: 2})
	requests := []prom.SelectRequest{{Tenant: testTenant, Start: 10, End: 11}}
	want := catalogReplies(t, openCatalogTestReader(t, f.config), requests)
	cfg := f.config
	cfg.CatalogPrefix = testCatalog
	f.advance(t, owner, 2)
	root, pointer, _ := f.current(t)
	shard := catalogShard(testCatalog, root.Owners[0].Owner, root.Owners[0].Generations[1])
	shardPrefix := "prom-pub-v1/" + hex.EncodeToString([]byte(shard)) + "/"
	candidate := catalogRoot + testCatalog
	f.store.mu.Lock()
	var dataKey, indexKey string
	for key := range f.store.objects {
		if strings.HasPrefix(key, shardPrefix+"data/") {
			dataKey = key
		}
		if strings.HasPrefix(key, shardPrefix+"index/") {
			indexKey = key
		}
	}
	f.store.mu.Unlock()
	if dataKey == "" || indexKey == "" {
		t.Fatal("missing compact objects")
	}
	cases := []struct {
		name, key string
		rewrite   func([]byte) []byte
	}{
		{"missing root", candidate + "/root/" + pointer.Root, func([]byte) []byte { return nil }},
		{"wrong pointer boundary", candidate + "/current", func([]byte) []byte {
			wrong := pointer
			wrong.Floors = slices.Clone(pointer.Floors)
			wrong.Floors[0].LooseAfter++
			raw, _ := json.Marshal(wrong)
			return raw
		}},
		{"missing index", indexKey, func([]byte) []byte { return nil }},
		{"corrupt data", dataKey, func(raw []byte) []byte {
			changed := bytes.Clone(raw)
			changed[len(changed)-1] ^= 1
			return changed
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f.store.mu.Lock()
			original := f.store.objects[tc.key]
			f.store.objects[tc.key] = tc.rewrite(original)
			f.store.mu.Unlock()
			defer func() {
				f.store.mu.Lock()
				f.store.objects[tc.key] = original
				f.store.mu.Unlock()
			}()
			assertCatalogReplies(t, openCatalogTestReader(t, cfg), requests, want)
			strict := cfg
			strict.BlockUploadsPrefix = ""
			if r, err := OpenS3Reader(t.Context(), strict, ReaderOptions{}); err == nil {
				r.Close()
				t.Fatal("catalog-only reader accepted incomplete or corrupt inventory")
			}
		})
	}
}

func TestS3CatalogAmendmentIsAtomic(t *testing.T) {
	t.Parallel()
	f := newCatalogFixture(t)
	owner := v2part.PartID{1}
	f.publish(t, owner, 1, 1, testTenant, points.Point{Timestamp: 10, Value: 1})
	f.advance(t, owner, 1)
	root, oldPointer, oldETag := f.current(t)
	previous, _ := catalogDigest(root.Owners[0].Generations[0].Manifest)
	cfg := f.config
	cfg.CatalogPrefix = testCatalog
	r := newReader(ReaderOptions{})
	t.Cleanup(func() { _ = r.Close() })
	s, err := newS3ReadSource(cfg, r, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	d := &s3PublicationDiscovery{source: s, prefix: cfg.BlockUploadsPrefix, timeout: time.Second,
		loaded: make(map[string]struct{}), catalog: &s3CatalogDiscovery{prefix: testCatalog}}
	if err := d.refresh(t.Context(), r, 2); err != nil {
		t.Fatal(err)
	}
	requests := []prom.SelectRequest{{Tenant: testTenant, Start: 10, End: 11}}
	wantOld := catalogReplies(t, r, requests)
	dir := f.seal(t, owner, 1, 1, testTenant, points.Point{Timestamp: 10, Value: 1}, points.Point{Timestamp: 11, Value: 2})
	f.store.setFault(func(w http.ResponseWriter, _ *http.Request, key string, persisted bool) bool {
		if !persisted && strings.Contains(key, "/index/") {
			publicationHTTPError(w, 403, "AccessDenied")
			return true
		}
		return false
	})
	amend := func() error {
		return f.writer.publishCatalogGeneration(t.Context(), testCatalog, dir, owner, 1, 1, previous, true, false, nil)
	}
	if err := amend(); err == nil {
		t.Fatal("published incomplete amendment")
	}
	if _, still, _ := f.current(t); !reflect.DeepEqual(still, oldPointer) {
		t.Fatalf("pointer changed before verification: %+v", still)
	}
	if err := d.refresh(t.Context(), r, 2); err != nil {
		t.Fatal(err)
	}
	assertCatalogReplies(t, r, requests, wantOld)

	// A lost response after the conditional PUT is reconciled by reading
	// the exact proposed pointer. No stale writer may restore the old root.
	f.store.setFault(func(w http.ResponseWriter, _ *http.Request, key string, persisted bool) bool {
		if persisted && key == catalogRoot+testCatalog+"/current" {
			publicationHTTPError(w, 403, "AccessDenied")
			return true
		}
		return false
	})
	if err := amend(); err != nil {
		t.Fatal(err)
	}
	f.store.setFault(nil)
	root, newPointer, _ := f.current(t)
	if root.Owners[0].Generations[0].Revision != 2 || newPointer.Root == oldPointer.Root {
		t.Fatal("amendment did not advance")
	}
	oldBody, err := json.Marshal(oldPointer)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.writer.advanceCatalog(t.Context(), testCatalog, oldETag, oldBody, nil); err == nil {
		t.Fatal("stale CAS advanced the pointer")
	}
	if err := d.refresh(t.Context(), r, 2); err != nil {
		t.Fatal(err)
	}
	rows, err := r.Select(t.Context(), requests[0])
	if err != nil || len(rows) != 1 || len(rows[0].Samples) != 2 || rows[0].Samples[1].Value != 2 {
		t.Fatalf("amended view: %+v, %v", rows, err)
	}
	wantNew := catalogReplies(t, r, requests)

	// Removing both the new root and the legacy slot leaves the pinned
	// verified generation available, including the late sample.
	f.store.mu.Lock()
	delete(f.store.objects, catalogRoot+testCatalog+"/root/"+newPointer.Root)
	delete(f.store.objects, f.writer.sealKey(owner, 1))
	f.store.mu.Unlock()
	// Invalidate the cached receipt to simulate reading a corrupt proposal.
	d.catalog.pin = ""
	if err := d.refresh(t.Context(), r, 2); !errors.Is(err, ErrS3Incomplete) {
		t.Fatalf("refresh with both discovery routes incomplete: %v", err)
	}
	assertCatalogReplies(t, r, requests, wantNew)
}

func TestS3CatalogRejectsInvalidCoverage(t *testing.T) {
	t.Parallel()
	digest := sha256.Sum256([]byte("manifest"))
	generation := catalogGeneration{First: 1, Last: 2, Precedence: 2, Revision: 1, Manifest: hex.EncodeToString(digest[:]),
		Tenants: []catalogTenant{{Tenant: testTenant, MinMS: 10, MaxMS: 12}}}
	for _, change := range []func(*catalogOwner){
		func(o *catalogOwner) { o.LooseAfter++ },
		func(o *catalogOwner) { o.Generations[0].First = 2 },
		func(o *catalogOwner) { o.Generations[0].Precedence = 1 },
		func(o *catalogOwner) { o.Generations[0].Manifest = "invalid" },
		func(o *catalogOwner) { o.Generations[0].Manifest = strings.Repeat("a", 66) },
		func(o *catalogOwner) { o.Generations[0].Tenants[0].MinMS = 13 },
	} {
		g := generation
		g.Tenants = slices.Clone(g.Tenants)
		owner := catalogOwner{catalogFloor: catalogFloor{Owner: strings.Repeat("1", 32), LooseAfter: 2}, Generations: []catalogGeneration{g}}
		change(&owner)
		if err := (queryCatalog{Seals: "test", Owners: []catalogOwner{owner}}).validate(); !errors.Is(err, ErrS3Corrupt) {
			t.Fatalf("accepted invalid catalog owner %+v: %v", owner, err)
		}
	}
}

func TestS3CatalogOpensMergedGeneration(t *testing.T) {
	t.Parallel()
	f := newCatalogFixture(t)
	owner := v2part.PartID{1}
	dirs := []string{
		f.seal(t, owner, 1, 2, testTenant, points.Point{Timestamp: 10, Value: 1}),
		f.seal(t, owner, 3, 5, testTenant, points.Point{Timestamp: 11, Value: 2}),
	}
	var seals []FloatSeal
	for i, span := range [][2]uint64{{1, 2}, {3, 5}} {
		dir, first, last := dirs[i], span[0], span[1]
		if err := f.writer.PublishSeal(t.Context(), dir, owner, first, last); err != nil {
			t.Fatal(err)
		}
		seal, err := OpenFloatSeal(t.Context(), dir, owner, first, last, true)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = seal.Close() })
		seals = append(seals, seal)
	}
	dir := filepath.Join(t.TempDir(), "archive")
	view, _, err := PublishFloatArchive(t.Context(), dir, owner, 1, 5, seals, true, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := view.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.writer.publishCatalogGeneration(t.Context(), testCatalog, dir, owner, 1, 5, v2part.Digest{}, false, false, nil); err != nil {
		t.Fatal(err)
	}
	root, _, _ := f.current(t)
	g := root.Owners[0].Generations[0]
	if g.Seal || g.First != 1 || g.Last != 5 || root.Owners[0].LooseAfter != 5 ||
		!slices.Equal(g.Tenants, []catalogTenant{{Tenant: testTenant, MinMS: 10, MaxMS: 11}}) {
		t.Fatalf("wrong merged generation: %+v", root)
	}
	req := prom.SelectRequest{Tenant: testTenant, Start: 10, End: 11}
	legacy := openCatalogTestReader(t, f.config)
	legacyReplies := catalogReplies(t, legacy, []prom.SelectRequest{req})

	cfg := f.config
	cfg.CatalogPrefix, cfg.BlockUploadsPrefix = testCatalog, ""
	r := openCatalogTestReader(t, cfg)
	merged := catalogReplies(t, r, []prom.SelectRequest{req})
	if !bytes.Equal(legacyReplies[0].Wire, merged[0].Wire) || !slices.Equal(legacyReplies[0].Labels, merged[0].Labels) {
		t.Fatalf("merged archive changed the sample or label reply: %+v, %+v", legacyReplies[0], merged[0])
	}
	if bytes.Equal(legacyReplies[0].Chunks, merged[0].Chunks) {
		t.Fatal("fixture no longer demonstrates why automatic publication must preserve seal chunk boundaries")
	}
}

func BenchmarkS3CatalogWithoutPointer(b *testing.B) {
	for _, cfg := range []struct {
		name, prefix string
	}{{"off", ""}, {"fallback", testCatalog}} {
		b.Run(cfg.name, func(b *testing.B) {
			f := newCatalogFixture(b)
			f.publish(b, v2part.PartID{1}, 1, 1, testTenant, points.Point{Timestamp: 10, Value: 1})
			f.config.CatalogPrefix = cfg.prefix
			reader := openCatalogTestReader(b, f.config)
			req := prom.SelectRequest{Tenant: testTenant, Start: 10, End: 10}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				rows, err := reader.Select(b.Context(), req)
				if err != nil || len(rows) != 1 || len(rows[0].Samples) != 1 {
					b.Fatalf("select: %+v, %v", rows, err)
				}
			}
		})
	}
}
