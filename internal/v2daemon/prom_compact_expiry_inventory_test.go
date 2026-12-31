package v2daemon

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prompart"
)

func TestPrometheusManagedCompactOrphanInventory(t *testing.T) {
	x := makeCompactExpiryFixture(t, false, "")
	p := x.p
	sweep := func() error {
		return p.catalogExpiry.SweepCompactOrphanRoots(t.Context(), p.verifyRemoteRecoveryBase)
	}
	endpoints := []struct {
		name, prefix string
		server       *journalObjectTestServer
	}{
		{"primary", compactTestPrefix, x.source},
		{"mirror", x.mirrorRead.CatalogPrefix, x.mirror},
	}
	rootPrefix := "prom-query-catalog-v1/" + compactTestPrefix + "/root/"
	currentRoot := fmt.Sprintf("%s%x", rootPrefix, p.journalLease.CheckpointFrontier().Base.Catalog.Root)
	var root struct {
		Owners []struct {
			Generations []struct{ Manifest string }
		}
	}
	require(t, json.Unmarshal(x.source.snapshot()[currentRoot].data, &root))
	if len(root.Owners) != 1 || len(root.Owners[0].Generations) != 2 {
		t.Fatal("expected a warmed checkpoint retaining two archive generations")
	}
	older := root.Owners[0].Generations[0].Manifest

	require(t, sweep()) // Stage and mark a strict predecessor.
	var plan struct {
		Expiry struct {
			OrphanRoot string
			Mirror     bool
		}
		Keys []struct{ Key string }
	}
	var marked int
	objects := x.source.snapshot()
	for key := range objects {
		if strings.Contains(key, "/compact-expiry/") && strings.HasSuffix(key, "/mark") {
			marked++
			require(t, json.Unmarshal(objects[strings.TrimSuffix(key, "/mark")].data, &plan))
		}
	}
	if marked != 1 || plan.Expiry.OrphanRoot == "" || currentRoot == rootPrefix+plan.Expiry.OrphanRoot || len(plan.Keys) != 1 {
		t.Fatalf("expected one marked predecessor, got %d marks and plan %+v", marked, plan)
	}
	x.advance(reclaimTestGrace)
	for _, e := range endpoints {
		t.Run(e.name+" corrupt surviving archive", func(t *testing.T) {
			var key string
			for candidate, kind := range expiryGenerationKeys(e.server.snapshot(), e.prefix, fmt.Sprintf("%x", p.id), older) {
				if kind == "index" {
					key = candidate
				}
			}
			original := e.server.snapshot()[key]
			if key == "" || len(original.data) == 0 || original.checksum == "" || original.etag == "" {
				t.Fatal("missing surviving index identity")
			}
			damaged := original
			damaged.data = bytes.Clone(original.data)
			damaged.data[len(damaged.data)-1] ^= 1
			e.server.replaceCatalogTestObject(key, damaged)
			defer e.server.replaceCatalogTestObject(key, original)
			e.server.mu.Lock()
			e.server.checksumHeadPrefix = "prom-pub-v1/"
			e.server.gets = nil
			e.server.mu.Unlock()
			primary, mirror := x.source.snapshot(), x.mirror.snapshot()
			sourceDeletes, mirrorDeletes := x.source.catalogTestDeleteCalls(), x.mirror.catalogTestDeleteCalls()
			if err := sweep(); !errors.Is(err, prompart.ErrS3Corrupt) {
				t.Fatalf("orphan sweep accepted corrupt surviving bytes: %v", err)
			}
			e.server.mu.Lock()
			read := slices.Contains(e.server.gets, key)
			e.server.mu.Unlock()
			if !read {
				t.Fatal("orphan sweep did not fetch the damaged index")
			}
			requireInventoryUnchanged(t, x.source, primary, sourceDeletes)
			requireInventoryUnchanged(t, x.mirror, mirror, mirrorDeletes)
		})
	}

	target := x.source
	if plan.Expiry.Mirror {
		target = x.mirror
	}
	predecessor := plan.Keys[0].Key
	if _, exists := target.snapshot()[predecessor]; !exists {
		t.Fatal("marked root was absent before delete")
	}
	targetDeletes := target.catalogTestDeleteCalls()
	// The guarded visitor may mark the other endpoint or wrap its cursor
	// before it revisits the already eligible plan.
	for range 6 {
		require(t, sweep())
		if _, exists := target.snapshot()[predecessor]; !exists {
			break
		}
	}
	if _, exists := target.snapshot()[predecessor]; exists || target.catalogTestDeleteCalls() <= targetDeletes {
		t.Fatal("healthy sweep did not delete the marked predecessor")
	}
	settled := func() bool {
		for _, e := range endpoints {
			roots := 0
			for key := range e.server.snapshot() {
				if strings.Contains(key, "/compact-expiry/") {
					return false
				}
				if strings.HasPrefix(key, "prom-query-catalog-v1/"+e.prefix+"/root/") {
					roots++
				}
			}
			if roots != 1 {
				return false
			}
		}
		return true
	}
	for i := 0; i < 12 && !settled(); i++ {
		x.advance(reclaimTestGrace)
		require(t, sweep())
	}
	if !settled() {
		t.Fatal("the primary and mirror did not drain their orphan work")
	}

	resetReads := func() {
		for _, e := range endpoints {
			e.server.mu.Lock()
			e.server.gets, e.server.lists = nil, nil
			e.server.mu.Unlock()
		}
	}
	checkArchiveReads := func(t *testing.T, want bool) {
		t.Helper()
		for _, e := range endpoints {
			prefix := "prom-pub-v1/" + hex.EncodeToString([]byte("prom-query-catalog-v1/"+e.prefix+"/generation/"))
			e.server.mu.Lock()
			read := slices.ContainsFunc(e.server.gets, func(key string) bool { return strings.HasPrefix(key, prefix) })
			e.server.mu.Unlock()
			if read != want {
				t.Errorf("%s archive bodies read = %t, want %t", e.name, read, want)
			}
		}
	}
	for _, visit := range []struct {
		name string
		run  func() error
	}{
		{"empty orphan tick", sweep},
		{"empty draft tick", func() error { return p.catalogExpiry.Sweep(t.Context(), p.verifyRemoteRecoveryBase) }},
	} {
		t.Run(visit.name, func(t *testing.T) {
			resetReads()
			primary, mirror := x.source.snapshot(), x.mirror.snapshot()
			sourceDeletes, mirrorDeletes := x.source.catalogTestDeleteCalls(), x.mirror.catalogTestDeleteCalls()
			frontier := p.journalLease.CheckpointFrontier()
			require(t, visit.run())
			checkArchiveReads(t, false)
			for i, e := range endpoints {
				e.server.mu.Lock()
				listed := slices.Clone(e.server.lists)
				e.server.mu.Unlock()
				// One root page per endpoint and one plan page on the primary.
				// The guarded visitor would also run its cursor-based listings.
				if len(listed) != 2-i || listed[len(listed)-1] != "prom-query-catalog-v1/"+e.prefix+"/root/" {
					t.Errorf("%s unexpected empty inventory listings: %v", e.name, listed)
				}
			}
			requireInventoryUnchanged(t, x.source, primary, sourceDeletes)
			requireInventoryUnchanged(t, x.mirror, mirror, mirrorDeletes)
			if p.journalLease.CheckpointFrontier() != frontier {
				t.Fatal("empty inventory advanced the owner frontier")
			}
		})
	}

	for _, fault := range []struct {
		name string
		list func(http.ResponseWriter) bool
	}{
		{"truncated inventory", func(w http.ResponseWriter) bool {
			fmt.Fprint(w, "<ListBucketResult><IsTruncated>true</IsTruncated><KeyCount>0</KeyCount>"+
				"<NextContinuationToken>next</NextContinuationToken></ListBucketResult>")
			return true
		}},
		{"pointer changed during inventory", func(w http.ResponseWriter) bool {
			object := x.source.objects[compactPrimaryCurrent]
			object.etag = `"changed-during-inventory"`
			x.source.objects[compactPrimaryCurrent] = object
			return false
		}},
	} {
		t.Run(fault.name, func(t *testing.T) {
			resetReads()
			deleteCalls := x.source.catalogTestDeleteCalls() + x.mirror.catalogTestDeleteCalls()
			injected := false
			x.source.mu.Lock()
			x.source.listHook = func(w http.ResponseWriter, r *http.Request) bool {
				if injected || r.URL.Query().Get("prefix") != rootPrefix || r.URL.Query().Get("start-after") != "" {
					return false
				}
				injected = true
				return fault.list(w)
			}
			x.source.mu.Unlock()
			t.Cleanup(func() {
				x.source.mu.Lock()
				x.source.listHook = nil
				x.source.mu.Unlock()
			})
			require(t, sweep())
			x.source.mu.Lock()
			sawFault := injected
			x.source.mu.Unlock()
			if !sawFault {
				t.Fatal("inventory fault was not reached")
			}
			checkArchiveReads(t, true)
			if x.source.catalogTestDeleteCalls()+x.mirror.catalogTestDeleteCalls() != deleteCalls {
				t.Fatal("fallback dispatched a DELETE on the settled catalog")
			}
		})
	}
}

func requireInventoryUnchanged(t *testing.T, endpoint *journalObjectTestServer, before map[string]journalObject, deletes int) {
	t.Helper()
	if endpoint.catalogTestDeleteCalls() != deletes {
		t.Fatal("inventory dispatched a DELETE")
	}
	if !maps.EqualFunc(before, endpoint.snapshot(), func(a, b journalObject) bool {
		return a.etag == b.etag && a.checksum == b.checksum && bytes.Equal(a.data, b.data)
	}) {
		t.Fatal("inventory changed remote objects or cursor receipts")
	}
}
