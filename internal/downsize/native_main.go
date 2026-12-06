package downsize

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
	hashing "github.com/go-graphite/go-carbon/internal/downsize/buckyhash"

	"github.com/go-graphite/go-carbon/internal/storehttp"
)

// nativeRangeNames caps every native range at the receiver limit; tests lower it.
var nativeRangeNames = int64(chunkstore.NativeMaxRangeNames)

// Cleanup is best effort: native intents and receipts, rather than source-pin
// release, protect resume. Keep remote cleanup inside the CLI stop budget.
const stopCleanupTimeout = 2 * time.Second

type nativeController struct {
	*mover
	mu              sync.Mutex
	sessions        map[string]*nativeRemoteSession
	issued          atomic.Int64
	committedWindow bool
}

func runNative(ctx context.Context, o options) error {
	if o.delete || o.reconcile || o.blockReads || o.observeOnly != 0 || o.localSources != "" || o.localTarget != "" {
		return errors.New("native phase1 requires a copy-only range plan without replacement/legacy local-source modes")
	}
	if o.streams < 0 || o.maxBatches < 0 {
		return errors.New("invalid native concurrency/scope")
	}
	p, err := readPlanStructure(o.plan, false)
	if err != nil {
		return err
	}
	if err := resolveNativeWindow(&o, p); err != nil {
		return err
	}
	if o.nativeWindow != nil && (!o.bulkOnly || o.mergeSession != "") {
		return errors.New("windowed plans require --bulk-only; metric fallback cannot preserve a time window")
	}
	if len(p.Whole) > 0 {
		return errors.New("native phase1 is combine/resize, not whole-store replacement")
	}
	if !o.apply {
		for _, r := range p.Streams {
			event("would_native_copy", map[string]any{"plan_id": p.PlanID, "stream": r.Path, "source": r.sourceURL, "target": r.targetURL, "metrics": r.Metrics, "window": o.nativeWindow, "then": "native snapshot; streaming SST; create-if-absent; durable receipt; same-journal deferred combine"})
		}
		return nil
	}
	if o.localLab {
		for _, r := range p.Streams {
			if !loopbackOrigin(r.sourceURL) || !loopbackOrigin(r.targetURL) {
				return errors.New("local lab requires loopback endpoints")
			}
		}
	}
	if o.deleteMode == "" {
		o.deleteMode = "auto"
	}
	journalPlan := p.PlanID + fmt.Sprintf(":delete=false:mode=%s", o.deleteMode)
	if o.nativeWindow != nil {
		journalPlan += fmt.Sprintf(":window=%d,%d", o.nativeWindow.From, o.nativeWindow.Until)
	}
	if o.mergeSession != "" {
		journalPlan += ":merge=" + o.mergeSession
	}
	j, err := openJournal(o.state, journalPlan)
	if err != nil {
		return err
	}
	defer j.close()
	j.preserveRows = true
	if o.deferredOnly {
		for _, t := range j.tasks {
			if t.Native != nil && t.Native.Intent {
				return errors.New("resolve unacknowledged native ranges before --deferred-only")
			}
		}
	}
	if o.deferredRange != "" {
		t, ok := j.tasks[o.deferredRange]
		if !ok || t.Kind != "native-range" || t.Native == nil || t.Native.Intent {
			return errors.New("--deferred-range must identify an acknowledged native journal range")
		}
	}
	client := &http.Client{Transport: storehttp.NewTransport(&http.Transport{MaxIdleConns: runtime.NumCPU() * 4, MaxIdleConnsPerHost: runtime.NumCPU() * 2}), CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	m := &mover{options: o, planData: p, journal: j, client: client}
	c := &nativeController{mover: m, sessions: make(map[string]*nativeRemoteSession)}
	defer c.release()
	hosts := make(map[string]bool)
	targets := make(map[string]bool)
	for _, r := range p.Streams {
		hosts[r.sourceURL] = true
		hosts[r.targetURL] = true
		targets[r.targetURL] = true
	}
	workers := o.streams
	for host := range hosts {
		var capability struct {
			Protocol                              int
			NativeAbsentOnly, DurableRangeReceipt bool
			NativeExactCombine                    bool
			NativeTimeWindow                      bool
			NativeDeferredCombine                 bool
			NativePinnedMerge                     bool
			CPULimit                              int
			Node                                  string
		}
		if _, err := m.requestOnce(ctx, host, "/v1/native/capabilities", nil, &capability); err != nil {
			return fmt.Errorf("native build required on %s: %w", host, err)
		}
		if capability.Protocol != 1 || !capability.NativeAbsentOnly || !capability.DurableRangeReceipt {
			return fmt.Errorf("unsupported native capability on %s", host)
		}
		if o.nativeWindow != nil && !capability.NativeTimeWindow {
			return fmt.Errorf("native time-window build required on %s", host)
		}
		if o.mergeSession != "" && !capability.NativePinnedMerge {
			return fmt.Errorf("pinned merge build required on %s; upgrade hosts before copying", host)
		}
		if o.bulkCombine && targets[host] && !capability.NativeExactCombine {
			return fmt.Errorf("native exact combine build required on %s", host)
		}
		if o.bulkCombine && targets[host] && !capability.NativeDeferredCombine {
			return fmt.Errorf("native deferred combine build required on %s", host)
		}
		if !o.localLab {
			matched := false
			for _, ring := range []topology{p.Spec.Old, p.Spec.New} {
				for _, member := range ring.Nodes {
					endpoint, e := origin(member.Endpoint)
					if e != nil {
						return e
					}
					if endpoint != host {
						continue
					}
					node, e := hashing.NewNodeParser(member.Node)
					if e != nil {
						return e
					}
					if capability.Node != node.Server {
						return fmt.Errorf("native physical identity mismatch on %s: %s != %s", host, capability.Node, node.Server)
					}
					matched = true
				}
			}
			if !matched {
				return fmt.Errorf("native host absent from plan: %s", host)
			}
		}
		if o.streams == 0 && targets[host] {
			workers += max(1, capability.CPULimit)
		}
	}
	if workers == 0 {
		workers = runtime.NumCPU()
	}
	event("native_operation", map[string]any{"plan_id": p.PlanID, "operation": j.operation, "state": o.state, "workers": workers, "hardware_sized": o.streams == 0, "source_barrier": o.nativeSourceBarrier})
	if err := runNativeRoutes(ctx, p.Streams, workers, o.nativeSourceBarrier, c.route); err != nil {
		return err
	}
	var deferred int64
	for _, t := range j.tasks {
		if t.Native != nil {
			for i := range t.Native.Receipt.Count {
				if !t.Native.done(i) {
					deferred++
				}
			}
		} else if t.Phase != "done" {
			deferred += t.End - t.Start
		}
	}
	event("native_baseline_complete", map[string]any{"plan_id": p.PlanID, "deferred_names": deferred, "max_batches": o.maxBatches, "same_journal": true})
	if o.bulkOnly || o.maxBatches > 0 || deferred == 0 {
		return nil
	}
	// The native pass has no old governor. Only its explicit deferred work now
	// enters the unchanged reviewed metric engine and its existing safety policy.
	c.release()
	j.close()
	o.engine = "metric"
	o.bulkCombine = false
	return run(ctx, o)
}

type nativeRemoteSession struct {
	mu                sync.Mutex
	id                string
	ready             bool
	snapshotStartedAt time.Time
}

// These fsynced rows survive successful range completion and controller restarts.
// Backfill uses the earliest boundary for each donor and also covers cache/late
// points; SnapshotStartedAt is not an event-time lower bound.
type nativeSourceCheckpoint struct {
	ID, Source, MergeSession            string
	SnapshotStartedAt, SnapshotPinnedAt time.Time
	BackfillFromUnix                    int64
	BackfillFullRetention               bool
	CommittedWindow                     bool
}

func (c *nativeController) session(ctx context.Context, source string) (string, error) {
	c.mu.Lock()
	entry := c.sessions[source]
	if entry == nil {
		entry = &nativeRemoteSession{}
		c.sessions[source] = entry
	}
	c.mu.Unlock()
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.id != "" {
		if !entry.ready {
			return "", errors.New("native source snapshot boundary is not durable")
		}
		return entry.id, nil
	}
	var response nativeSourceCheckpoint
	if _, err := c.requestOnce(ctx, source, "/v1/native/source", struct {
		MergeSession    string
		CommittedWindow bool `json:",omitempty"`
	}{c.mergeSession, c.committedWindow}, &response); err != nil {
		return "", err
	}
	if len(response.ID) != 32 {
		return "", errors.New("invalid native source session")
	}
	if c.committedWindow && !response.CommittedWindow {
		// Close even an unsupported pin rather than retaining it on failure.
		entry.id, entry.ready = response.ID, false
		return "", errors.New("source does not support committed historical window snapshots")
	}
	entry.id = response.ID
	entry.snapshotStartedAt = response.SnapshotStartedAt
	if c.mergeSession != "" {
		if response.MergeSession != c.mergeSession || response.SnapshotStartedAt.IsZero() || response.SnapshotPinnedAt.Before(response.SnapshotStartedAt) || response.BackfillFromUnix != 0 || !response.BackfillFullRetention {
			return "", errors.New("invalid pinned merge snapshot boundary")
		}
		response.Source = source
		c.stateMu.Lock()
		err := c.journal.appendRow(journalRow{Operation: c.journal.operation, Plan: c.journal.plan, NativeSource: &response})
		c.stateMu.Unlock()
		if err != nil {
			return "", err
		}
		event("native_merge_snapshot", map[string]any{"boundary": response, "state": c.state})
	}
	entry.ready = true
	return response.ID, nil
}
func (c *nativeController) release() {
	c.mu.Lock()
	sessions := c.sessions
	c.sessions = make(map[string]*nativeRemoteSession)
	c.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), stopCleanupTimeout)
	defer cancel()
	var wg sync.WaitGroup
	for source, entry := range sessions {
		wg.Add(1)
		go func() {
			defer wg.Done()
			entry.mu.Lock()
			id := entry.id
			entry.id = ""
			entry.mu.Unlock()
			if id == "" {
				return
			}
			r, err := http.NewRequestWithContext(ctx, http.MethodDelete, source+"/v1/native/source/"+id, nil)
			if err != nil {
				return
			}
			if token := os.Getenv(c.tokenEnv); token != "" {
				r.Header.Set("X-Buckyd-Authorization", token)
			}
			response, err := c.client.Do(r)
			if err == nil {
				response.Body.Close()
			}
		}()
	}
	wg.Wait()
}

func (c *nativeController) route(ctx context.Context, r route) error {
	if c.maxBatches > 0 && c.issued.Load() >= c.maxBatches {
		return nil
	}
	c.stateMu.Lock()
	completed := c.journal.ranges(r.SHA256)
	c.stateMu.Unlock()
	if c.deferredRange != "" {
		var selected []task
		for _, t := range completed {
			if taskKey(t) == c.deferredRange {
				selected = append(selected, t)
			}
		}
		completed = selected
		if len(completed) == 0 {
			return nil
		}
	}
	// A prior importer already verified these immutable plan ordinals. No
	// new data operation needs their names, and parsing tens of millions of
	// completed rows delays a resumed native canary without verifying new work.
	if nativeStreamCovered(completed, r.Metrics, c.bulkCombine) {
		return nil
	}
	var names []string
	if err := c.planData.walk(r, func(_ int64, row planRow) error { names = append(names, row.Metric); return nil }); err != nil {
		return err
	}
	for _, pending := range completed {
		if pending.Native != nil && pending.Native.Intent {
			if pending.Start < 0 || pending.End > int64(len(names)) {
				return errors.New("native intent outside plan stream")
			}
			// A retry is still an attempted range in the approved bounded run.
			// Resolving a durable lost acknowledgement conservatively consumes
			// one too, so max1 cannot recover an intent and import a new gap.
			if c.maxBatches > 0 && c.issued.Add(1) > c.maxBatches {
				return nil
			}
			if err := c.executeRange(ctx, pending, names[pending.Start:pending.End]); err != nil {
				return err
			}
		}
		c.stateMu.Lock()
		pending = c.journal.tasks[taskKey(pending)]
		c.stateMu.Unlock()
		if c.bulkCombine && pending.Native != nil && !pending.Native.complete() {
			if pending.Start < 0 || pending.End > int64(len(names)) {
				return errors.New("native deferred range outside plan stream")
			}
			if c.maxBatches > 0 && c.issued.Add(1) > c.maxBatches {
				return nil
			}
			if err := c.executeDeferred(ctx, pending, names[pending.Start:pending.End], nil); err != nil {
				return err
			}
		}
	}
	if c.deferredOnly || c.deferredRange != "" {
		return nil
	}
	var cursor int64
	skip := 0
	for cursor < int64(len(names)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		for skip < len(completed) && completed[skip].End <= cursor {
			skip++
		}
		if skip < len(completed) && completed[skip].Start <= cursor {
			cursor = completed[skip].End
			continue
		}
		// The receiver rejects ranges above NativeMaxRangeNames, so a plan
		// stream longer than that (old 100k-name segments) is sent as fixed
		// sub-ranges from the cursor; resume skips the completed ones.
		end := min(int64(len(names)), cursor+nativeRangeNames)
		if skip < len(completed) {
			end = min(end, completed[skip].Start)
		}
		if c.maxBatches > 0 && c.issued.Add(1) > c.maxBatches {
			return nil
		}
		t := task{Kind: "native-range", Stream: r.SHA256, Start: cursor, End: end, Source: r.sourceURL, Target: r.targetURL}
		if err := c.executeRange(ctx, t, names[cursor:end]); err != nil {
			return err
		}
		cursor = end
	}
	return nil
}
func (c *nativeController) executeRange(ctx context.Context, t task, names []string) error {
	request := chunkstore.NativeRange{Operation: c.journal.operation, Plan: c.planData.PlanID, Stream: t.Stream, Source: t.Source, Start: t.Start, End: t.End, Names: names, Combine: c.bulkCombine, Window: c.nativeWindow, MergeSession: c.mergeSession}
	if t.Native != nil && t.Native.Intent {
		request.Combine = t.Native.Combine
	}
	session, err := c.session(ctx, t.Source)
	if err != nil {
		return err
	}
	identity, namesHash, err := request.Identity()
	if err != nil {
		return err
	}
	intent := t
	intent.Kind = "native-range"
	intent.Phase = "verified"
	intent.Proofs = nil
	intent.Names = nil
	intent.Native = &nativeRangeState{Intent: true, Combine: request.Combine, Receipt: chunkstore.NativeReceipt{Identity: identity, NamesSHA256: namesHash, Count: len(names)}}
	c.stateMu.Lock()
	err = c.journal.save(intent)
	c.stateMu.Unlock()
	if err != nil {
		return err
	}
	var receipt chunkstore.NativeReceipt
	transferStarted := time.Now()
	event("native_transfer", map[string]any{"source": t.Source, "target": t.Target, "stream": t.Stream, "start": t.Start, "end": t.End})
	if _, err := c.requestOnce(ctx, t.Target, "/v1/native/pull", struct {
		Range   chunkstore.NativeRange
		Session string
	}{request, session}, &receipt); err != nil {
		return err
	}
	if err := receipt.Validate(); err != nil {
		return err
	}
	if receipt.Identity != identity || receipt.NamesSHA256 != namesHash || receipt.Count != len(names) || receipt.CopiedCount+receipt.DeferredCount != len(names) || len(receipt.Copied) != (len(names)+7)/8 {
		return errors.New("native durable ack differs from plan range")
	}
	t.Bytes = receipt.Bytes
	t.Native = &nativeRangeState{Combine: request.Combine, Receipt: receipt, Done: bytes.Clone(receipt.Copied)}
	t.Phase = "verified"
	if t.Native.complete() {
		t.Phase = "done"
		if c.nativeWindow == nil {
			t.Native = nil
		}
	}
	c.stateMu.Lock()
	err = c.journal.save(t)
	c.stateMu.Unlock()
	if err != nil {
		return err
	}
	for _, skip := range receipt.Skipped {
		nativeSkipEvent(receipt.Identity, skip)
	}
	event("native_verified", map[string]any{"seconds": time.Since(transferStarted).Seconds(), "stream": t.Stream, "start": t.Start, "end": t.End, "bytes": receipt.Bytes, "copied_names": receipt.CopiedCount, "deferred_names": receipt.DeferredCount, "receipt": receipt.Identity, "window": c.nativeWindow, "boundary_skipped": receipt.WindowSkipped})
	return nil
}

// Phase 1 covers acknowledged deferrals only for its absence pass. Phase 2
// must revisit them, including any durable selection with a lost response.
func nativeStreamCovered(ranges []task, count int64, combine bool) bool {
	var end int64
	for _, t := range ranges {
		if t.Native != nil && (t.Native.Intent || combine && !t.Native.complete()) {
			return false
		}
		if t.Start > end {
			return false
		}
		if t.End > end {
			end = t.End
		}
	}
	return end >= count
}
