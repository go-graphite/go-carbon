package v2daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
	assert "github.com/stretchr/testify/require"
)

// spec: A verified compact replacement retires all 4 objects of an unheld child while preserving its held sibling.
func TestPerfPrometheusCompactChildRetirement(t *testing.T) {
	testPrometheusCompactChildRetirement(t, false)
}

func TestPrometheusCompactChildRetirementCrashCuts(t *testing.T) {
	testPrometheusCompactChildRetirement(t, true)
}

func testPrometheusCompactChildRetirement(t *testing.T, crashCuts bool) {
	t.Helper()
	ctx := t.Context()
	source, mirror, cfg := compactReclaimMirrorFixture(t, 21)
	cfg.CompactCascade = true
	p := openJournalTestStore(t, cfg)
	defer func() { require(t, p.Close()) }()
	advance := func(d time.Duration) {
		source.advanceRetentionTime(d)
		mirror.advanceRetentionTime(d)
	}
	sweep := func(ctx context.Context) error {
		return p.catalogExpiry.SweepCompactOrphanRoots(ctx, p.verifyRemoteRecoveryBase)
	}
	sweepN := func(n int) {
		t.Helper()
		for range n {
			require(t, sweep(ctx))
		}
	}
	proofs := func(done func([]byte) bool) {
		t.Helper()
		for i := 0; !done(source.snapshot()[compactLooseRegistry].data); i++ {
			assert.Less(t, i, 24, "proofs did not drain")
			advance(reclaimTestGrace)
			require(t, p.reclaim.SweepCompactProofs(ctx, p.verifyRemoteRecoveryBase))
		}
	}
	publishCompactReclaimArchive(t, p, 3, 4)
	require(t, p.publishCompactCheckpoint(ctx))
	proofs(func([]byte) bool { return compactProofDone(source) })
	work, err := p.reclaim.CompactReplacementWork(ctx)
	require(t, err)
	assert.Len(t, work.Inputs, 2)
	original := source.snapshot()
	childKeys := func(i int) map[string]string {
		return expiryGenerationKeys(original, compactTestPrefix, fmt.Sprintf("%x", p.id), fmt.Sprintf("%x", work.Inputs[i].Manifest))
	}
	target, sibling := childKeys(0), childKeys(1)
	assert.Len(t, target, 4)
	assert.Len(t, sibling, 4)
	siblingKey := slices.Sorted(maps.Keys(sibling))[0]
	before := p.journalLease.CheckpointFrontier().Base
	require(t, appendJournalTestPoint(t, p, 4*promHeadHalfBlockMS, 0x4014000000000000))
	require(t, p.Close())
	advance(2 * time.Second)
	p = openJournalTestStore(t, cfg)
	var want []sealRetirementReply
	if crashCuts {
		want = retirementReplies(t, p.Reader())
	}
	require(t, p.publishCompactCatalog(ctx))
	assert.NotEqual(t, before.Catalog, p.journalLease.CheckpointFrontier().Base.Catalog)
	proofs(func(raw []byte) bool { return !bytes.Contains(raw, []byte(`"Committed":`)) })
	assertTarget := func(count int) {
		t.Helper()
		current, got := source.snapshot(), 0
		for key := range target {
			if object, ok := current[key]; ok {
				assert.Equal(t, original[key].etag, object.etag, key)
				got++
			}
		}
		assert.Equal(t, count, got, "target keys left")
	}
	require(t, p.blockPublication.publisher.SetCatalogRetentionHold(ctx, compactTestPrefix,
		"static", prompart.CatalogHoldStatic, []string{siblingKey}))
	if !crashCuts {
		targetKeys := slices.Sorted(maps.Keys(target))
		for range 16 {
			sweepN(1)
			advance(reclaimTestGrace)
			current := source.snapshot()
			if !slices.ContainsFunc(targetKeys, func(key string) bool {
				_, exists := current[key]
				return exists
			}) {
				break
			}
		}
		assertTarget(0)
		for siblingKey := range sibling {
			assert.Equal(t, original[siblingKey].etag, source.snapshot()[siblingKey].etag, siblingKey)
		}
		return
	}
	cut := func(stage, key string, match func([]byte) bool, persist bool, count int) {
		t.Helper()
		runCompactChildCut(t, source, sweep, key, match, persist)
		crashRetirementOwner(t, source, p)
		mirror.advanceRetentionTime(31 * time.Second)
		cold := cfg
		cold.Path = t.TempDir()
		for _, config := range []PrometheusConfig{cold, cfg} {
			advance(2 * time.Second)
			p = openJournalTestStore(t, config)
			assert.Equal(t, want, retirementReplies(t, p.Reader()), stage)
			assertTarget(count)
			if config.Path == cold.Path {
				require(t, p.Close())
			}
		}
		t.Logf("%s: warm/cold HTTP match, %d target keys", stage, count)
	}
	matches := func(i int) func([]byte) bool {
		return func(raw []byte) bool { return compactChildPlanMatches(raw, work.Inputs[i]) }
	}
	any := func([]byte) bool { return true }
	cut("plan", "/compact-expiry/", matches(0), true, len(target))
	key := compactChildPlanKey(source.snapshot(), work.Inputs[0])
	assert.NotEmpty(t, key)
	assert.Empty(t, compactChildPlanKey(source.snapshot(), work.Inputs[1]), "static held sibling")
	cut("initial cursor", key+"/cursor", any, true, len(target))
	cut("mark", key+"/mark", any, true, len(target))
	sweepN(3)
	assertTarget(len(target))
	advance(reclaimTestGrace)
	cursor := func(next, pageEnd int) func([]byte) bool {
		return func(raw []byte) bool {
			var c struct{ Next, PageEnd int }
			return json.Unmarshal(raw, &c) == nil && c.Next == next && c.PageEnd == pageEnd
		}
	}
	from := 0
	for _, end := range []int{1, len(target)} {
		cut("page intent", key+"/cursor", cursor(from, end), true, len(target)-from)
		cut("batch before cursor advance", key+"/cursor", cursor(end, 0), false, len(target)-end)
		cut("cursor advance", key+"/cursor", cursor(end, 0), true, len(target)-end)
		from = end
	}
}

func compactChildPlanMatches(raw []byte, id prompart.CompactArchiveIdentity) bool {
	return bytes.Contains(raw, []byte(`"Replacement":`)) && bytes.Contains(raw, fmt.Appendf(nil, `"Manifest":"%x"`, id.Manifest))
}

func compactChildPlanKey(objects map[string]journalObject, id prompart.CompactArchiveIdentity) string {
	for key, obj := range objects {
		if strings.Contains(key, "/compact-expiry/") && compactChildPlanMatches(obj.data, id) {
			return key
		}
	}
	return ""
}

func runCompactChildCut(t *testing.T, source *journalObjectTestServer, sweep func(context.Context) error,
	key string, match func([]byte) bool, keep bool,
) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var hit atomic.Bool
	setCheckpointTestHook(source, func(w http.ResponseWriter, r *http.Request, raw []byte, persist func()) {
		if !strings.Contains(r.URL.Path, key) || !match(raw) || !hit.CompareAndSwap(false, true) {
			persist()
			return
		}
		if keep {
			persist()
		}
		cancel()
		journalObjectError(w, http.StatusForbidden, "AccessDenied")
	})
	defer setCheckpointTestHook(source, nil)
	for range 20 {
		err := sweep(ctx)
		if hit.Load() {
			return
		}
		require(t, err)
	}
	t.Fatalf("never reached persistence cut for %s", key)
}
