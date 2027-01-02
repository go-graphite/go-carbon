package prompart

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
)

func TestS3CatalogReaderPinSurvivesSwapAndGrace(t *testing.T) {
	t.Parallel()
	f := newCatalogFixture(t)
	var serverTime atomic.Int64
	serverTime.Store(1_800_000_000)
	f.store.mu.Lock()
	f.store.now = func() time.Time { return time.Unix(serverTime.Load(), 0) }
	f.store.mu.Unlock()

	id := v2part.PartID{1}
	f.publish(t, id, 1, 1, "one", points.Point{Timestamp: 10, Value: 1})
	f.advance(t, id, 1)
	first, previous, _ := f.current(t)
	owner := hex.EncodeToString(id[:])
	oldGeneration := first.Owners[0].Generations[0]
	pin, _ := catalogDigest(oldGeneration.Manifest)
	oldKey := s3ObjectKey(catalogShard(testCatalog, owner, oldGeneration), "manifest", pin)

	s := f.writer.source
	d := &s3PublicationDiscovery{source: s, prefix: f.config.BlockUploadsPrefix, timeout: time.Second,
		loaded: make(map[string]struct{}), catalog: &s3CatalogDiscovery{prefix: testCatalog}}
	r := newReader(ReaderOptions{})
	defer r.Close()
	if err := d.refresh(t.Context(), r, 1); err != nil {
		t.Fatal(err)
	}
	req := prom.SelectRequest{Tenant: "one", Start: 10, End: 10}
	rows, err := r.Select(t.Context(), req)
	if err != nil || len(rows) != 1 || rows[0].Samples[0].Value != 1 {
		t.Fatalf("initial catalog query: %+v, %v", rows, err)
	}

	// Simulate a reader pin across a publisher's amendment. Refresh can
	// obtain the new remote lease while the old inventory is still in use.
	swapped := make(chan error, 1)
	stateWritten := make(chan struct{})
	rootDir := f.seal(t, id, 1, 1, "one", points.Point{Timestamp: 10, Value: 2})
	r.mu.RLock()
	if err := f.writer.publishCatalogGeneration(t.Context(), testCatalog, rootDir, id, 1, 1, pin, true, false, nil); err != nil {
		r.mu.RUnlock()
		t.Fatal(err)
	}
	f.store.setFault(func(_ http.ResponseWriter, _ *http.Request, key string, persisted bool) bool {
		if persisted && key == catalogStateKey(testCatalog) {
			close(stateWritten)
		}
		return false
	})
	go func() { swapped <- d.refresh(t.Context(), r, 1) }()
	select {
	case <-stateWritten:
		r.mu.RUnlock()
	case err := <-swapped:
		r.mu.RUnlock()
		t.Fatalf("catalog refresh ended before acquiring its lease: %v", err)
	case <-time.After(time.Second):
		r.mu.RUnlock()
		t.Fatal("catalog refresh did not pin the proposed root")
	}
	if err := <-swapped; err != nil {
		t.Fatal(err)
	}
	f.store.setFault(nil)
	if rows, err := r.Select(t.Context(), req); err != nil || len(rows) != 1 || rows[0].Samples[0].Value != 2 {
		t.Fatalf("amended catalog query: %+v, %v", rows, err)
	}
	state, err := s.readCatalogState(t.Context(), testCatalog)
	if err != nil {
		t.Fatal(err)
	}
	var oldUntil time.Time
	for _, hold := range state.state.Holds {
		if hold.Kind == catalogHoldReader && slices.Contains(hold.Keys, oldKey) {
			oldUntil = hold.Until
		}
	}
	if oldUntil.IsZero() {
		t.Fatal("amendment lost the old reader's exact publication hold")
	}
	if grace := oldUntil.Sub(time.Unix(serverTime.Load(), 0)); grace < catalogReadLeaseTTL+intakeRetentionMinimumGrace {
		t.Fatalf("reader grace too short: %v", grace)
	}

	c, err := s.committedCatalog(t.Context(), testCatalog, f.config.BlockUploadsPrefix)
	if err != nil {
		t.Fatal(err)
	}
	anchor := c.anchor(testCatalog, id)
	l := &IntakeJournalLease{checkpoint: &intakeCheckpointLease{IntakeCheckpointFrontier: IntakeCheckpointFrontier{
		Owner: id, Base: IntakeCheckpointBase{Through: 1, Link: v2part.Digest{1}, Digest: v2part.Digest{2}, Catalog: anchor},
	}}}
	guard, err := f.writer.CatalogRetentionGuard(testCatalog, l, nil)
	if err != nil {
		t.Fatal(err)
	}
	checkHold := func(want bool) {
		t.Helper()
		err := guard(t.Context(), func(ctx context.Context, roots IntakeRetentionRoots) error {
			if _, held := roots.Held[oldKey]; held != want {
				t.Fatalf("old reader hold = %t, want %t", held, want)
			}
			// A second controller cannot add roots in the gap between
			// this read and a guarded delete.
			return f.writer.SetCatalogRetentionHold(ctx, testCatalog, "racing-static", CatalogHoldStatic, []string{oldKey})
		})
		if !errors.Is(err, ErrS3CatalogCoverage) {
			t.Fatalf("racing hold crossed a live sweep fence: %v", err)
		}
	}
	serverTime.Store(oldUntil.Unix())
	checkHold(true)
	staleState, err := s.readCatalogState(t.Context(), testCatalog)
	if err != nil {
		t.Fatal(err)
	}
	checkHold(true) // Same floor and live hold set, with a completed fence between reads.
	if err := s.installCatalogHold(t.Context(), testCatalog, f.config.BlockUploadsPrefix, "stale-static",
		catalogHold{Kind: CatalogHoldStatic, Keys: []string{oldKey}}, staleState); err == nil {
		t.Fatal("an old hold registration crossed a completed sweep fence")
	}
	serverTime.Store(oldUntil.Unix() + 1)
	checkHold(false)

	// A durable floor also rejects a root with the same ordinal boundary
	// and an older revision on a freshly started reader.
	oldRaw, err := json.Marshal(previous)
	if err != nil {
		t.Fatal(err)
	}
	f.store.mu.Lock()
	currentKey := catalogRoot + testCatalog + "/current"
	currentRaw := bytes.Clone(f.store.objects[currentKey])
	f.store.objects[currentKey] = oldRaw
	f.store.mu.Unlock()
	t.Cleanup(func() {
		f.store.mu.Lock()
		defer f.store.mu.Unlock()
		f.store.objects[currentKey] = currentRaw
	})
	cfg := f.config
	cfg.CatalogPrefix = testCatalog
	if cold, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{}); !errors.Is(err, ErrS3CatalogCoverage) {
		if cold != nil {
			_ = cold.Close()
		}
		t.Fatalf("fresh reader accepted an ordinal-equal catalog rollback: %v", err)
	}
}

func TestS3CatalogOwnerAnchorPreservesRecovery(t *testing.T) {
	f := newCatalogFixture(t)
	id := v2part.PartID{1}
	recovery := strings.Repeat("a", 64)
	prior := queryCatalog{
		Seals: f.config.BlockUploadsPrefix,
		Owners: []catalogOwner{{
			catalogFloor: catalogFloor{Owner: hex.EncodeToString(id[:]), LooseAfter: 1},
			Generations: []catalogGeneration{{
				First: 1, Last: 1, Precedence: 1, Revision: 1,
				Manifest: strings.Repeat("b", 64), Recovery: recovery,
			}},
		}},
	}
	raw, pin, err := catalogRootBytes(prior)
	if err != nil {
		t.Fatal(err)
	}
	f.store.mu.Lock()
	f.store.objects[catalogRoot+testCatalog+"/root/"+hex.EncodeToString(pin[:])] = raw
	f.store.mu.Unlock()
	anchor := IntakeCatalogAnchor{Scope: catalogScope(testCatalog, prior.Seals), Root: pin, Through: 1}

	for _, tc := range []struct {
		name, recovery string
		want           error
	}{
		{name: "preserved", recovery: recovery},
		{name: "changed", recovery: strings.Repeat("c", 64), want: ErrS3CatalogCoverage},
		{name: "dropped", want: ErrS3CatalogCoverage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := queryCatalog{Seals: prior.Seals, Owners: slices.Clone(prior.Owners)}
			current.Owners[0].Generations = slices.Clone(prior.Owners[0].Generations)
			g := &current.Owners[0].Generations[0]
			g.Revision++
			g.Manifest = strings.Repeat("d", 64)
			g.Recovery = tc.recovery
			_, currentPin, err := catalogRootBytes(current)
			if err != nil {
				t.Fatal(err)
			}
			c := committedCatalog{root: current, pointer: catalogPointer{Root: hex.EncodeToString(currentPin[:])}}
			if err := f.writer.source.verifyCatalogAnchor(t.Context(), testCatalog, c, id, anchor); !errors.Is(err, tc.want) {
				t.Fatalf("verify amended catalog against owner anchor: got %v, want %v", err, tc.want)
			}
		})
	}
}

func TestS3CatalogOwnerRecordMaximumWidth(t *testing.T) {
	c := &intakeCheckpointLease{binding: v2part.Digest{1}, IntakeCheckpointFrontier: IntakeCheckpointFrontier{
		Owner: v2part.PartID{2}, Journal: ^uint64(0) - 1, Checkpoint: ^uint64(0) - 2, Digest: v2part.Digest{3},
		Increment: IntakeCheckpointIncrement{Through: ^uint64(0) - 3, Digest: v2part.Digest{4}, Epoch: v2part.PartID{5}},
		Base: IntakeCheckpointBase{Through: ^uint64(0) - 4, Link: v2part.Digest{6}, Digest: v2part.Digest{7},
			Catalog: IntakeCatalogAnchor{Scope: v2part.Digest{8}, Root: v2part.Digest{9}, Through: ^uint64(0) - 1}},
	}}
	token := strings.Repeat("x", 26)
	for _, first := range []uint64{0, c.Base.Through + 1} {
		for _, bound := range []int64{0, math.MaxInt64} {
			c.Base.FirstLoose, c.RetainedBeforeMS = first, bound
			raw := c.appendOwner([]byte(token))
			if len(raw)+len("released ") > intakeCheckpointOwnerLimit {
				t.Fatalf("maximum owner record exceeds read limit: %d", len(raw))
			}
			parsed := &intakeCheckpointLease{binding: c.binding}
			if got, err := parseIntakeCheckpointOwner(string(raw), parsed, false); err != nil || got != token ||
				parsed.IntakeCheckpointFrontier != c.IntakeCheckpointFrontier {
				t.Fatalf("owner catalog anchor round trip: %+v, %v", parsed.IntakeCheckpointFrontier, err)
			}
		}
	}
}

func TestS3CatalogExpiryKeepsReaderHoldThroughGrace(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newCatalogFixture(t)
	var serverTime atomic.Int64
	serverTime.Store(1_800_000_000)
	f.store.mu.Lock()
	f.store.now = func() time.Time { return time.Unix(serverTime.Load(), 0) }
	f.store.mu.Unlock()
	owner := v2part.PartID{1}
	f.publish(t, owner, 1, 1, "one", points.Point{Timestamp: 10, Value: 1})
	f.advance(t, owner, 1)
	before, _, etag := f.current(t)
	g := before.Owners[0].Generations[0]
	pin, _ := catalogDigest(g.Manifest)
	key := s3ObjectKey(catalogShard(testCatalog, before.Owners[0].Owner, g), "manifest", pin)
	cfg := f.config
	cfg.CatalogPrefix = testCatalog
	openCatalogTestReader(t, cfg)
	state, err := f.writer.source.readCatalogState(ctx, testCatalog)
	if err != nil {
		t.Fatal(err)
	}
	var until time.Time
	for _, hold := range state.state.Holds {
		if hold.Kind == catalogHoldReader && slices.Contains(hold.Keys, key) {
			until = hold.Until
		}
	}
	if until.Before(time.Unix(serverTime.Load(), 0).Add(intakeRetentionMinimumGrace)) {
		t.Fatalf("reader hold %v does not cover minimum grace", until)
	}

	after := before
	after.Owners = slices.Clone(before.Owners)
	after.Owners[0].RetainedBeforeMS = 11
	after.Owners[0].Generations = nil
	if !after.follows(before) || before.follows(after) {
		t.Fatal("whole expiry is not a one-way catalog transition")
	}
	if err := f.writer.commitCatalog(ctx, testCatalog, etag, after, nil); err != nil {
		t.Fatal(err)
	}
	c, err := f.writer.source.committedCatalog(ctx, testCatalog, cfg.BlockUploadsPrefix)
	if err != nil {
		t.Fatal(err)
	}
	base := IntakeCheckpointBase{Through: 1, Link: v2part.Digest{1}, Digest: v2part.Digest{2}, Catalog: c.anchor(testCatalog, owner)}
	l := &IntakeJournalLease{checkpoint: &intakeCheckpointLease{IntakeCheckpointFrontier: IntakeCheckpointFrontier{
		Owner: owner, Base: base, RetainedBeforeMS: 11,
	}}}
	plan := intakeDeletePlan{Expiry: &catalogExpiryIdentity{First: 1, Last: 1, MaxMS: 10, Manifest: g.Manifest},
		Keys: []intakeDeleteKey{{Key: key}}}
	guard := f.writer.catalogExpiryGuard(testCatalog, l)
	check := func(want bool) {
		t.Helper()
		if err := guard(ctx, func(_ context.Context, roots IntakeRetentionRoots) error {
			if blocked := retentionPlanBlocked(base, plan, roots); blocked != want {
				t.Errorf("expiry blocked by old reader = %t, want %t", blocked, want)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	serverTime.Add(int64(intakeRetentionMinimumGrace / time.Second))
	check(true)
	serverTime.Store(until.Unix() + 1)
	check(false)
}

func TestS3CatalogMigratesLooseReaderPin(t *testing.T) {
	f := newCatalogFixture(t)
	id := v2part.PartID{1}
	f.publish(t, id, 1, 1, "one", points.Point{Timestamp: 10, Value: 1})
	d := &s3PublicationDiscovery{source: f.writer.source, prefix: f.config.BlockUploadsPrefix, timeout: time.Second,
		loaded: make(map[string]struct{}), catalog: &s3CatalogDiscovery{prefix: testCatalog}}
	r := newReader(ReaderOptions{})
	defer r.Close()
	if err := d.refresh(t.Context(), r, 1); err != nil {
		t.Fatal(err)
	}
	slot := f.writer.sealKey(id, 1)
	if r.catalogLease == nil || d.catalog.pin != "" || len(d.catalog.mounted) != 1 {
		t.Fatal("loose fallback mounted without exactly one reader lease")
	}
	state, err := d.source.readCatalogState(t.Context(), testCatalog)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.state.Holds) != 1 {
		t.Fatalf("expected one initial remote reader pin, got %d", len(state.state.Holds))
	}
	for _, hold := range state.state.Holds {
		if !slices.Contains(hold.Keys, slot) || len(hold.Keys) != 5 {
			t.Fatalf("loose slot and its query closure were not pinned: %v", hold.Keys)
		}
	}
	f.advance(t, id, 1)
	if err := d.refresh(t.Context(), r, 1); err != nil {
		t.Fatal(err)
	}
	state, err = d.source.readCatalogState(t.Context(), testCatalog)
	if err != nil {
		t.Fatal(err)
	}
	root := catalogRoot + testCatalog + "/root/" + d.catalog.pin
	var old, current bool
	for _, hold := range state.state.Holds {
		old = old || slices.Contains(hold.Keys, slot)
		current = current || slices.Contains(hold.Keys, root) && !slices.Contains(hold.Keys, slot)
	}
	if len(state.state.Holds) != 2 || !old || !current {
		t.Fatalf("swap was missing the old or the new exact hold: %+v", state.state.Holds)
	}
}

// spec: A catalog fence with a 5-second request timeout allows a startup retry delay of at most 41 seconds.
func TestPerfCatalogFenceWaitBound(t *testing.T) {
	source := s3ReadSource{timeout: 5 * time.Second}
	now := time.Unix(1_800_000_000, 0)
	for _, tc := range []struct {
		name      string
		remaining time.Duration
		seals     string
		clock     time.Duration
		want      time.Duration
	}{
		{"at deadline", 0, "blocks", 1, time.Second},
		{"at bound", 41 * time.Second, "blocks", 1, 41 * time.Second},
		{"over bound", 41*time.Second + time.Nanosecond, "blocks", 1, 0},
		{"wrong scope", time.Second, "other", 1, 0},
		{"missing clock", time.Second, "blocks", 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			receipt := catalogStateReceipt{now: now, clock: tc.clock, etag: "revision",
				state: managedCatalogState{Seals: tc.seals, Fence: "held", FenceUntil: now.Add(tc.remaining)}}
			err := source.withCatalogFence(t.Context(), "catalog", "blocks", receipt, func(context.Context, *catalogFence) error {
				t.Fatal("an active fence permitted catalog mutation")
				return nil
			})
			if !errors.Is(err, ErrS3CatalogCoverage) {
				t.Fatalf("error = %v, want catalog coverage refusal", err)
			}
			if wait := CatalogFenceWait(errors.Join(err)); wait != tc.want {
				t.Fatalf("wait = %s, want %s", wait, tc.want)
			}
			if wait := CatalogFenceWait(errors.Join(err, errors.New("release failed"))); wait != 0 {
				t.Fatalf("wait = %s after a concurrent failure, want no retry", wait)
			}
		})
	}
}
