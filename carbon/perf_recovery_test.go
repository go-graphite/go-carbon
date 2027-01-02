package carbon

import (
	"bytes"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"math"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/cache"
	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/recovery/capturetest"
	"github.com/go-graphite/go-carbon/points"
	"github.com/klauspost/compress/zstd"
	"github.com/zeebo/xxh3"
)

func perfFunction(t *testing.T, file, name string) *ast.FuncDecl {
	t.Helper()
	parsed, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, declaration := range parsed.Decls {
		if function, ok := declaration.(*ast.FuncDecl); ok && function.Name.Name == name {
			return function
		}
	}
	t.Fatalf("no %s function in %s", name, file)
	return nil
}

func perfSelectorPosition(body ast.Node, name string) token.Pos {
	var first token.Pos
	ast.Inspect(body, func(node ast.Node) bool {
		if selector, ok := node.(*ast.SelectorExpr); ok && selector.Sel.Name == name && first == token.NoPos {
			first = selector.Pos()
		}
		return true
	})
	return first
}

// spec: Checking the 3 replay cancellation channels never enters a select that locks multiple channels.
func TestPerfCaptureCancellationLockFanout(t *testing.T) {
	function := perfFunction(t, "startup_spool.go", "waitCaptureUntil")
	selects := 0
	ast.Inspect(function.Body, func(node ast.Node) bool {
		statement, ok := node.(*ast.SelectStmt)
		if !ok {
			return true
		}
		selects++
		channels, defaults := 0, 0
		for _, branch := range statement.Body.List {
			if branch.(*ast.CommClause).Comm == nil {
				defaults++
			} else {
				channels++
			}
		}
		if channels != 1 || defaults != 1 {
			t.Errorf("cancellation select has %d channel cases and %d defaults", channels, defaults)
		}
		return true
	})
	if selects != 3 {
		t.Fatalf("checked %d cancellation channels, want 3", selects)
	}
}

// spec: With 1 unfinished input tail, background checkpoint recovery stays gated until intake opens and the tail is ready.
func TestPerfCaptureTailGatesCheckpointRecovery(t *testing.T) {
	function := perfFunction(t, "pending_restore.go", "restoreWithPendingReads")
	checked := false
	ast.Inspect(function.Body, func(node ast.Node) bool {
		background, ok := node.(*ast.GoStmt)
		if !ok {
			return true
		}
		body, ok := background.Call.Fun.(*ast.FuncLit)
		if !ok {
			return true
		}
		recoverAt := perfSelectorPosition(body, "RecoverPending")
		if recoverAt == token.NoPos {
			return true
		}
		var inputAt, tailAt token.Pos
		ast.Inspect(body, func(node ast.Node) bool {
			clause, ok := node.(*ast.CommClause)
			if !ok {
				return true
			}
			receive, ok := clause.Comm.(*ast.ExprStmt)
			if !ok {
				return true
			}
			channel, ok := receive.X.(*ast.UnaryExpr)
			if !ok || channel.Op != token.ARROW {
				return true
			}
			switch operand := channel.X.(type) {
			case *ast.Ident:
				if operand.Name == "inputReady" {
					inputAt = channel.Pos()
				}
			case *ast.SelectorExpr:
				if operand.Sel.Name == "legacyDone" {
					tailAt = channel.Pos()
				}
			}
			return true
		})
		checked = inputAt != token.NoPos && inputAt < tailAt && tailAt < recoverAt
		return false
	})
	if !checked {
		t.Fatal("background recovery must wait for both intake and the tail")
	}
}

// spec: The saved read index warmup is queued before the 1 ordered dump restore call.
func TestPerfIndexWarmupOverlapsDump(t *testing.T) {
	function := perfFunction(t, "app.go", "restoreBeforeReceivers")
	warm, restore := perfSelectorPosition(function.Body, "WarmupIndex"), perfSelectorPosition(function.Body, "Restore")
	if warm == token.NoPos || restore == token.NoPos || warm >= restore {
		t.Fatal("saved index warmup does not precede dump decoding")
	}
}

// spec: Pending recovery queues saved catalog warmup before the 1 wait for checkpoint verification.
func TestPerfPendingCatalogWarmupOverlapsCheckpoint(t *testing.T) {
	function := perfFunction(t, "pending_restore.go", "restoreWithPendingReads")
	warm := perfSelectorPosition(function.Body, "WarmupIndexWithPending")
	checkpoint := perfSelectorPosition(function.Body, "wait")
	if warm == token.NoPos || checkpoint == token.NoPos || warm >= checkpoint {
		t.Fatal("pending catalog warmup does not precede the checkpoint wait")
	}
}

// spec: With 1 orphaned capture epoch, startup opens its capture receiver before opening storage, even without a handoff claim.
func TestPerfOrphanCaptureBeforeStorage(t *testing.T) {
	start := perfFunction(t, "app.go", "StartContext")
	captureAt, storageAt := perfSelectorPosition(start.Body, "startStartupInput"), perfSelectorPosition(start.Body, "startStorage")
	if captureAt == token.NoPos || storageAt == token.NoPos || captureAt >= storageAt {
		t.Fatal("capture must start before storage opens")
	}
	capture := perfFunction(t, "startup_input.go", "tryStartupInput")
	checked := false
	ast.Inspect(capture.Body, func(node ast.Node) bool {
		expression, ok := node.(*ast.IfStmt)
		if !ok || len(expression.Body.List) != 1 || perfSelectorPosition(expression.Cond, "handoffClaim") == token.NoPos {
			return true
		}
		if _, returns := expression.Body.List[0].(*ast.ReturnStmt); !returns {
			return true
		}
		ast.Inspect(expression.Cond, func(node ast.Node) bool {
			if negation, ok := node.(*ast.UnaryExpr); ok && negation.Op == token.NOT {
				if name, ok := negation.X.(*ast.Ident); ok && name.Name == "orphanedCapture" {
					checked = true
				}
			}
			return true
		})
		return true
	})
	if !checked || perfSelectorPosition(capture.Body, "NewInheritedCapture") == token.NoPos {
		t.Fatal("a missing handoff claim must not bypass orphan capture")
	}
}

// spec: The shutdown WAL keeps intake open until the 1 cache dump sync completes.
func TestPerfShutdownIntakeWaitsForDumpSync(t *testing.T) {
	function := perfFunction(t, "grace.go", "DumpStop")
	var waitAt token.Pos
	ast.Inspect(function.Body, func(node ast.Node) bool {
		if receive, ok := node.(*ast.UnaryExpr); ok && receive.Op == token.ARROW {
			if channel, ok := receive.X.(*ast.Ident); ok && channel.Name == "cacheSynced" {
				waitAt = receive.Pos()
			}
		}
		return true
	})
	handoffAt := perfSelectorPosition(function.Body, "startInputHandover")
	if waitAt == token.NoPos || handoffAt == token.NoPos || waitAt >= handoffAt {
		t.Fatal("intake handoff can precede the cache dump sync")
	}
}

// spec: After 1 saved metric loads into cache, native copy need not wait for that metric to persist.
func TestPerfNativeCopyWaitsForLoadingOnly(t *testing.T) {
	function := perfFunction(t, "pending_restore.go", "restoreWithPendingReads")
	loaded := token.NoPos
	ast.Inspect(function.Body, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok || len(call.Args) != 1 {
			return true
		}
		callee, isIdent := call.Fun.(*ast.Ident)
		argument, isChannel := call.Args[0].(*ast.Ident)
		if isIdent && isChannel && callee.Name == "close" && argument.Name == "loadedDone" {
			loaded = call.Pos()
		}
		return true
	})
	recoverAt := perfSelectorPosition(function.Body, "RecoverPending")
	drainAt := perfSelectorPosition(function.Body, "PendingScanOutstanding")
	if recoverAt == token.NoPos || !(recoverAt < loaded && loaded < drainAt) {
		t.Fatal("the saved-history load signal must precede persistence drain")
	}
}

// spec: Capture capacity conversion saturates at 9,223,372,036,854,775,807 bytes rather than wrapping to a negative budget.
func TestPerfStartupCapacityConversion(t *testing.T) {
	if got := startupCapacityBytes(math.MaxUint64); got != math.MaxInt64 {
		t.Fatalf("startup capacity wraps or loses headroom: %d", got)
	}
}

// spec: Startup capture leaves at least 2/3 of available memory outside recovery and per-shard buffers and 3/4 of free disk outside its spool, limiting append and replay fanout to 64 partitions.
func TestPerfStartupCaptureCapacity(t *testing.T) {
	for _, host := range []struct {
		threads      int
		memory, disk int64
	}{{4, 256 << 20, 4 << 30}, {32, 8 << 30, 64 << 30}, {128, 64 << 30, 128 << 30}} {
		policy := chooseStartupPolicy(host.threads, host.memory, host.disk)
		buffers := int64(policy.shards) * (int64(policy.readBuffer) + int64(policy.writeBuffer))
		if buffers <= 0 || policy.recoveryBytes <= 0 || buffers+policy.recoveryBytes > host.memory/3 || policy.spoolBytes <= 0 || policy.spoolBytes > host.disk/4 {
			t.Fatalf("%d threads: capture budgets %d recovery bytes plus %d buffer bytes of %d RAM and %d spool bytes of %d free disk", host.threads, policy.recoveryBytes, buffers, host.memory, policy.spoolBytes, host.disk)
		}
		if policy.shards > 64 {
			t.Fatalf("%d threads: append and replay fan out to %d partitions, want at most 64", host.threads, policy.shards)
		}
	}
}

// spec: A nonpositive capture convergence margin imposes 0 time limits on continued intake.
func TestPerfCaptureDoesNotTimeOutUnderBacklog(t *testing.T) {
	for _, margin := range []int64{-1, 0} {
		if limit := captureTimeLimit(1<<20, margin); limit >= 0 {
			t.Errorf("capture margin %d sets an intake limit of %v", margin, limit)
		}
	}
}

// spec: The direct capture fence waits at most 251 milliseconds for an unapplied reader frontier.
func TestPerfCaptureFenceWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		shard := &startupShard{requests: make(chan startupAppend)}
		owner := &startupInput{shards: []*startupShard{shard}}
		notReady := errors.New("frontier not applied")
		go func() {
			for request := range shard.requests {
				request.fenced <- notReady
			}
		}()
		defer close(shard.requests)
		begin := time.Now()
		if err := owner.sealForDirect(); !errors.Is(err, notReady) {
			t.Fatalf("fence returned %v", err)
		}
		if elapsed := time.Since(begin); elapsed < 250*time.Millisecond || elapsed > 251*time.Millisecond {
			t.Fatalf("unapplied frontier held the fence for %v", elapsed)
		}
	})
}

// spec: An eligible capture must remain caught up for at least 5 seconds before switching to direct journalled input.
func TestPerfCaptureDirectDelay(t *testing.T) {
	owner := &startupInput{releaseLog: func() error { return nil }}
	owner.historyReady.Store(true)
	owner.sink.Store(&startupSink{
		startLog:  func() (func() error, error) { return nil, nil },
		directAdd: func(*points.Points) {},
	})
	start := time.Unix(100, 0)
	owner.maybeDirect(start)
	owner.maybeDirect(start.Add(5*time.Second - 1))
	if owner.historyBlocksDirect.Load() {
		t.Fatal("direct cutover was attempted before five stable seconds")
	}
	owner.maybeDirect(start.Add(5 * time.Second))
	if !owner.historyBlocksDirect.Load() {
		t.Fatal("direct cutover was not attempted after five stable seconds")
	}
}

type perfCaptureAdmission struct {
	batched        bool
	checks, prices int
}

func (admission *perfCaptureAdmission) HasRecoveryCapacityBatch(int, int64) bool {
	admission.checks++
	return true
}

func (admission *perfCaptureAdmission) RecoveryMetricBytes([]byte) int64 {
	admission.prices++
	return 0
}

func (admission *perfCaptureAdmission) RecoveryBatchingEnabled() bool { return admission.batched }

type perfCaptureResolver struct {
	perfCaptureAdmission
	core     *cache.Cache
	resolves int
}

func (admission *perfCaptureResolver) ResolveRecoveryMetric(name []byte) cache.RecoveryMetric {
	admission.resolves++
	return admission.core.ResolveRecoveryMetric(name)
}

func perfCaptureWire(t *testing.T, frames int) []byte {
	t.Helper()
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	var wire []byte
	for index := range frames {
		record := points.OnePoint("perf.capture", float64(index), int64(index)).AppendBinary(nil)
		wire = append(wire, capturetest.Encode(encoder, record, nil, 1)...)
	}
	return wire
}

func checkPerfCaptureReplay(t *testing.T, frames, wantCalls int, batched bool) {
	t.Helper()
	wire := perfCaptureWire(t, frames)
	admission := &perfCaptureAdmission{batched: batched}
	calls, cursors, total := 0, 0, 0
	var last int64
	sink := &startupSink{admission: admission, add: func(record *points.Points, _ *cache.RecoverySource) {
		calls++
		total += len(record.Data)
	}}
	owner := &startupInput{policy: startupCapturePolicy{readBuffer: 64 << 10}}
	count, err := owner.replayCaptureBatches(bytes.NewReader(wire), nil, sink, func(cursor int64, _ int) {
		cursors++
		last = cursor
	})
	if err != nil || count != frames || total != frames || last != int64(len(wire)) {
		t.Fatalf("replayed %d/%d points through byte %d/%d: %v", total, count, last, len(wire), err)
	}
	if admission.checks != wantCalls || calls != wantCalls || cursors != wantCalls {
		t.Fatalf("admission checks=%d, cache calls=%d, cursors=%d; want %d each", admission.checks, calls, cursors, wantCalls)
	}
}

// spec: A 33-frame capture fixture with one repeated metric uses 2 admission checks, 2 cache calls and 2 cursor advances.
func TestPerfCaptureReplayBatchCalls(t *testing.T) { checkPerfCaptureReplay(t, 33, 2, true) }

// spec: With batch recovery disabled, 3 capture frames advance 3 physical cursors even for one repeated metric.
func TestPerfCaptureReplayLegacyCursors(t *testing.T) { checkPerfCaptureReplay(t, 3, 3, false) }

// spec: Preparing 8 capture records for one ordinary metric resolves its recovery identity once and performs 0 separate name-price lookups.
func TestPerfCaptureReplayResolvesOnce(t *testing.T) {
	admission := &perfCaptureResolver{core: cache.New()}
	sink := &startupSink{admission: admission}
	var raw []byte
	for index := range 8 {
		raw = points.OnePoint("perf.capture", float64(index), int64(index)).AppendBinary(raw)
	}
	var batch captureBatch
	if err := batch.prepare(raw, sink); err != nil {
		t.Fatal(err)
	}
	if admission.resolves != 1 || admission.prices != 0 || batch.count != 8 {
		t.Fatalf("resolved=%d priced=%d points=%d", admission.resolves, admission.prices, batch.count)
	}
}

// spec: Capture append combines 8 records for one ordinary metric into 1 journal frame and 1 replay group.
func TestPerfCaptureAppendCoalescesRecords(t *testing.T) {
	owner, err := openStartupInputWithPolicy(filepath.Join(t.TempDir(), "capture"), startupCapturePolicy{
		shards: 1, writeBuffer: 2 << 20, segmentBytes: 16 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer owner.close()
	var raw []byte
	for index := range 8 {
		raw = points.OnePoint("perf.capture", float64(index), int64(index)).AppendBinary(raw)
	}
	shard := owner.shards[0]
	if err := shard.Write(raw, 8); err != nil {
		t.Fatal(err)
	}
	segment := shard.current.Load()
	replay, err := inputlog.NewSegmentReplay(segment.file)
	if err != nil {
		t.Fatal(err)
	}
	defer replay.Close()
	frontier := segment.size.Load()
	records, end, total, err := replay.NextBorrowed(frontier)
	if err != nil || len(records) != 1 || total != 8 || end != frontier {
		t.Fatalf("first frame holds %d points in %d groups at %d/%d: %v", total, len(records), end, frontier, err)
	}
	if _, _, _, err := replay.NextBorrowed(frontier); !errors.Is(err, io.EOF) {
		t.Fatalf("expected end of journal after one frame: %v", err)
	}
}

// spec: With 2 journal points and a cache limit of 1, startup performs 0 synchronous journal replays during capture.
func TestPerfJournalCaptureDefersReplay(t *testing.T) {
	settings := NewConfig()
	settings.InputLog.Enabled = true
	settings.InputLog.Path = filepath.Join(t.TempDir(), "journal")
	settings.InputLog.SyncInterval = Duration{time.Hour}
	writer := New("")
	writer.Config, writer.Cache = settings, cache.New()
	defer writer.Cache.Stop()
	if err := writer.openInputLog(writer.Cache); err != nil {
		t.Fatal(err)
	}
	defer writer.closeInputLog()
	stamp := time.Now().Unix()
	writer.Cache.Add(points.OnePoint("perf.journal.first", 1, stamp))
	writer.Cache.Add(points.OnePoint("perf.journal.second", 2, stamp))
	if err := writer.syncInputLog(); err != nil {
		t.Fatal(err)
	}
	writer.closeInputLog()
	app := New("")
	app.Config, app.Cache = settings, cache.New()
	defer app.Cache.Stop()
	app.Cache.SetMaxSize(1)
	if err := app.openInputLog(app.Cache); err != nil {
		t.Fatal(err)
	}
	defer app.closeInputLog()
	if !app.inputLog.Load().NeedsReplay() {
		t.Fatal("journal fixture has no replayable points")
	}
	legacy := &startupShard{}
	legacy.first.Store(&startupSegment{})
	app.startupInput = &startupInput{journalOnly: true, legacy: legacy, path: filepath.Join(t.TempDir(), "capture")}
	if err := app.replayInputLog(app.Cache); err != nil {
		t.Fatal(err)
	}
	if got := app.Cache.Size(); got != 0 {
		t.Fatalf("synchronous replay added %d journal points", got)
	}
}

// spec: Replaying 2 tail metrics on 2 partitions allows either partition to progress while the other is blocked.
func TestPerfReplayTailIndependentPartitions(t *testing.T) {
	first, second := "first", "second"
	for xxh3.HashString(first)%2 == xxh3.HashString(second)%2 {
		second += "x"
	}
	input := points.OnePoint(first, 1, 1).AppendBinary(nil)
	input = points.OnePoint(second, 2, 1).AppendBinary(input)
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		progress, done := make(chan struct{}), make(chan error, 1)
		go func() {
			_, err := replayInputTailReader(bytes.NewReader(input), 2, func(record *points.Points) {
				if record.Metric == first {
					<-release
				} else {
					close(progress)
				}
			})
			done <- err
		}()
		synctest.Wait()
		select {
		case <-progress:
		default:
			t.Error("unrelated metric could not progress")
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}
