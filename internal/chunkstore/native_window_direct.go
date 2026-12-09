package chunkstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"time"

	"github.com/cockroachdb/pebble"
)

const nativeWindowBatchBytes = 16 << 20

// ErrNativeWindowChanged means no part of the range was published. A pull can
// retry on the same donor pin, or let the controller split the unchanged range.
var ErrNativeWindowChanged = fmt.Errorf("native window target changed or is busy: %w", ErrConflict)

type nativeWindowName struct {
	piece         nativeCombinePrepared
	expected      Metadata
	origin        TransferVersion
	keys          []RelayoutKV // only new IDs are bound at commit
	hasDonorCells bool
}

type nativeWindowPlan struct {
	batch      *pebble.Batch
	receipt    NativeReceipt
	names      []nativeWindowName
	epochs     []uint64
	newBytes   int
	arena      transferArena
	floatCodec bool
	references bool
}

// NativeWindowDirectImport publishes a fresh combine window and its ordinary
// receipt in one synced batch. An older intent still owns its range identity.
func (s *Store) NativeWindowDirectImport(ctx context.Context, request NativeRange, input io.Reader) (NativeReceipt, error) {
	return s.NativeWindowDirectImportChecked(ctx, request, input, nil)
}

// ErrNativeWindowPaused reports that a canary health gate closed before commit.
var ErrNativeWindowPaused = errors.New("native window direct admission paused")

// NativeWindowDirectImportChecked rechecks the external canary health gate
// after stream preparation and before any data is published.
func (s *Store) NativeWindowDirectImportChecked(ctx context.Context, request NativeRange, input io.Reader, healthy func() bool) (NativeReceipt, error) {
	receipt, err := s.nativeWindowDirectImport(ctx, request, input, healthy, false)
	if errors.Is(err, errNativeWindowOldIntent) {
		return s.NativeImport(ctx, request, input)
	}
	return receipt, err
}

var errNativeWindowOldIntent = errors.New("native window already has a staged intent")

func (s *Store) nativeWindowDirectImport(ctx context.Context, request NativeRange, input io.Reader, healthy func() bool, shadow bool) (receipt NativeReceipt, err error) {
	ctx, cancel := s.NativeTransferContext(ctx)
	defer cancel()
	if !request.Combine || request.Window == nil {
		return receipt, ErrFormat
	}
	if err := ValidateNativeNames(request.Names); err != nil {
		return receipt, err
	}
	if request.Selection != nil {
		request.Candidates = request.Selection
	}
	identity, hash, err := request.Identity()
	if err != nil {
		return receipt, err
	}
	release, err := s.admitNative(ctx)
	if err != nil {
		return receipt, err
	}
	defer release()
	unlock, err := s.lockNativeRange(ctx, identity)
	if err != nil {
		return receipt, err
	}
	defer unlock()
	if failure := s.nativeFailure.Load(); failure != nil {
		return receipt, failure.err
	}
	if receipt, err = s.readNativeReceipt(ctx, request); !errors.Is(err, pebble.ErrNotFound) {
		return receipt, err
	}
	if _, err := s.readNativeCombineIntent(identity); !errors.Is(err, pebble.ErrNotFound) {
		if err == nil {
			err = errNativeWindowOldIntent
		}
		return receipt, err
	}
	if s.readOnly {
		return receipt, ErrReadOnly
	}
	if err := errors.Join(ctx.Err(), s.checkNativeReady(), s.fileOwnershipError(), s.nativeDiskCheck()); err != nil {
		return receipt, err
	}
	receipt = NativeReceipt{Identity: identity, NamesSHA256: hash, Count: len(request.Names), Copied: make([]byte, (len(request.Names)+7)/8)}
	p := nativeWindowPlan{batch: s.db.NewBatch(), receipt: receipt}
	defer p.batch.Close()
	began := time.Now()
	err = s.planNativeWindow(ctx, request, input, &p, shadow)
	s.nativeWindowStats.planNanos.Add(uint64(time.Since(began)))
	if err == nil {
		switch {
		case shadow:
			// Bind a complete hypothetical batch so shadow also checks the
			// ordinary receipt and the final mutation budget.
			_, err = s.finishNativeWindowBatch(ctx, &p, nativeWindowAllocates(p.names), true)
			if err == nil {
				s.recordNativeWindowShadow(p.names, p.batch.Len())
			}
		case healthy != nil && !healthy():
			err = ErrNativeWindowPaused
		default:
			err = s.commitNativeWindow(ctx, &p)
		}
	}
	if err != nil && !shadow {
		s.nativeCounters.errors.Add(1)
	}
	return p.receipt, err
}

func (s *Store) planNativeWindow(ctx context.Context, request NativeRange, input io.Reader, plan *nativeWindowPlan, shadow bool) error {
	// One slot owns both the per-name work and range storage. Reserve for
	// Pebble batch growth, rebound keys, the decoder arena and the receipt.
	const rangeMemory = 6*nativeWindowBatchBytes + 4*nativeRangeMetadataBytes + 2*nativeMetricBytes
	workerMemory := s.nativeWorkerMemory()
	memory := min(workerMemory, int64(max(1, s.nativeCombineWorkers))*workerMemory-rangeMemory)
	if shadow {
		memory /= 4 // two independent plans and two materialized outputs
	}
	wire := &io.LimitedReader{R: input, N: nativeMetricBytes + 1}
	stream, err := s.newNativeCombineStream(wire, request)
	if err != nil {
		return err
	}
	epochs := make([]uint64, len(request.Names))
	for i, name := range request.Names {
		epochs[i] = s.mutationEpoch[s.metricStripe(name)].Load()
	}
	view := s.db.NewSnapshot()
	defer view.Close()
	walk := &transferReader{reader: view, native: true}
	defer walk.close()
	for range stream.Count {
		if err := ctx.Err(); err != nil {
			return err
		}
		record, ordinal, ready, err := stream.next(&plan.receipt)
		if wire.N == 0 {
			return ErrTransferLimit
		}
		if err != nil {
			return err
		}
		if !ready {
			continue
		}
		old, err := walk.metadata(record.Config.Name)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		walk.arena.free = walk.arena.slab
		name, err := s.planNativeWindowName(ctx, view, walk, request.Window, record, ordinal, old, memory, shadow)
		if err != nil {
			return err
		}
		if err := s.stageDirectWindowName(ctx, view, plan, &name); err != nil {
			return err
		}
		plan.names = append(plan.names, name)
		plan.epochs = append(plan.epochs, epochs[ordinal])
	}
	plan.receipt.Digest, plan.receipt.Bytes, err = stream.Finish()
	if wire.N == 0 {
		return ErrTransferLimit
	}
	return err
}

func (s *Store) planNativeWindowName(ctx context.Context, view pebble.Reader, walk *transferReader, window *NativeWindow, record TransferMetric, ordinal int, old Metadata, memory int64, shadow bool) (nativeWindowName, error) {
	if err := s.admitNativeWindowPatchWithin(record, record.Config, *window, memory, false); err != nil {
		return nativeWindowName{}, err
	}
	var leases transferSnapshotLeases
	defer leases.close()
	decoded, err := s.decodeNativeWindowRecord(ctx, record, *window, &leases)
	if err != nil {
		return nativeWindowName{}, err
	}
	s.checkContinuationIndexes(&record)
	meta := Metadata{MetricConfig: record.Config, Generation: 1, Revision: 1, LastUpdate: s.nextActivity(time.Time{}), Continuation: record.Continuation}
	if s.incrementalSource != "" {
		meta.FileMigration = FileReclaimed
	}
	piece := nativeCombinePrepared{nativeCombinePiece: nativeCombinePiece{Position: ordinal, Meta: nativeCombineMetadata(meta)}}
	p, keys, err := s.prepareNativeCombineSource(ctx, view, piece, record, old, 0, walk, window, &nativeWindowDecoded{snapshot: &decoded, memory: memory, direct: true})
	if err = nativeCombineSkip(&p, window, err); err != nil {
		return nativeWindowName{}, err
	}
	if old.ID == 0 && !p.Deferred {
		keys = record.Keys
	}
	if shadow {
		if err := s.compareNativeWindowName(ctx, view, walk, window, record, old, piece, p, keys, memory); err != nil {
			return nativeWindowName{}, err
		}
	}
	hasDonorCells := slices.ContainsFunc(decoded.Archives, func(archive Archive) bool {
		return slices.ContainsFunc(archive.Points, func(p Point) bool { return !math.IsNaN(p.Value) })
	})
	return nativeWindowName{piece: p, expected: old, origin: record.Version, keys: keys, hasDonorCells: hasDonorCells}, nil
}

func (s *Store) stageDirectWindowName(ctx context.Context, view pebble.Reader, plan *nativeWindowPlan, name *nativeWindowName) error {
	p := &name.piece
	switch {
	case p.Deferred:
	case p.InPlace:
		kv := s.newContinuationIO(ctx, view, plan.batch, Metadata(p.Old))
		kv.indexRevision = p.Meta.Revision
		for _, write := range p.Patch {
			if err := plan.checkSize(len(write.Key) + len(write.Value) + 32); err != nil {
				return err
			}
			var err error
			if write.Value == nil {
				err = kv.Delete(write.Key)
			} else {
				err = kv.Set(write.Key, write.Value)
			}
			if err != nil {
				return err
			}
		}
		p.Patch = nil
	default:
		if name.expected.ID != 0 {
			if err := s.visitNativeCombineRetirement(ctx, view, name.expected, func(key []byte) error {
				if err := plan.checkSize(len(key) + 8); err != nil {
					return err
				}
				return plan.batch.Delete(key, nil)
			}); err != nil {
				return err
			}
		}
		var payload int
		for _, entry := range name.keys {
			payload += len(entry.Key) + len(entry.Value) + 32
			plan.floatCodec = plan.floatCodec || p.Meta.Continuation && newFloatGroup(entry.Key, entry.Value)
			plan.references = plan.references || p.Meta.Continuation && referenceManifest(entry)
		}
		if err := plan.checkSize(payload); err != nil {
			return err
		}
		plan.newBytes += payload
		// Stream and target-reader arenas can be overwritten by the next name.
		// Clone only the keys destined for an ID that does not yet exist.
		keys := make([]RelayoutKV, 0, len(name.keys))
		for _, entry := range name.keys {
			data := plan.arena.alloc(len(entry.Key) + len(entry.Value))
			copy(data, entry.Key)
			copy(data[len(entry.Key):], entry.Value)
			keys = append(keys, RelayoutKV{data[:len(entry.Key):len(entry.Key)], data[len(entry.Key):]})
		}
		name.keys = keys
	}
	return nil
}

func (p *nativeWindowPlan) checkSize(extra int) error {
	if extra > nativeWindowBatchBytes-p.newBytes-p.batch.Len() {
		return fmt.Errorf("native window exceeds %d encoded mutation bytes: %w", nativeWindowBatchBytes, ErrTransferLimit)
	}
	return nil
}

func (s *Store) commitNativeWindow(ctx context.Context, plan *nativeWindowPlan) error {
	if err := s.nativeStep("direct-before-reserve"); err != nil {
		return err
	}
	names := make([]string, len(plan.names))
	for i, n := range plan.names {
		names[i] = n.piece.Meta.Name
	}
	started := time.Now()
	unlock, unchanged, err := s.reserveNativeWindowNames(ctx, names, plan.epochs)
	if err != nil {
		return err
	}
	defer func() { unlock() }()
	if err := errors.Join(ctx.Err(), s.fileOwnershipError()); err != nil {
		return err
	}
	for i, n := range plan.names {
		current, err := s.transferTargetCurrent(names[i], n.expected, unchanged[i])
		if err != nil {
			return err
		}
		if !current {
			return s.nativeWindowRetry()
		}
	}
	allocating := nativeWindowAllocates(plan.names)
	// The exact-name reservations also exclude foreground creation. The
	// allocator mutex is needed only for ranges binding new IDs.
	unlockSequence := func() {}
	if allocating {
		s.mu.Lock()
		unlockSequence = s.mu.Unlock
	}
	defer func() { unlockSequence() }()
	sidecars, err := s.finishNativeWindowBatch(ctx, plan, allocating, false)
	if err != nil {
		return err
	}
	if err := s.nativeStep("direct-before-commit"); err != nil {
		return err
	}
	if err := errors.Join(ctx.Err(), s.nativeDiskCheck()); err != nil {
		return err
	}
	began := time.Now()
	size := 0
	err = s.commitSidecarRecords(plan.batch, sidecars, func(batch *pebble.Batch) error {
		size = batch.Len()
		if err := plan.checkSize(0); err != nil {
			return err
		}
		if plan.floatCodec {
			if err := s.fenceFloatCodec(); err != nil {
				return err
			}
		}
		if plan.references {
			if err := s.fenceReferences(); err != nil {
				return err
			}
		}
		s.transferCommitMu.Lock()
		err := ctx.Err()
		if err == nil {
			err = s.db.ApplyNoSyncWait(batch, pebble.Sync)
			s.nativeWriteFailed(err)
		}
		s.transferCommitMu.Unlock()
		unlockSequence()
		unlockSequence = func() {}
		if err == nil {
			err = batch.SyncWait()
			s.nativeWriteFailed(err)
		}
		return err
	})
	if err != nil {
		return err
	}
	s.nativeWindowStats.commitNanos.Add(uint64(time.Since(began)))
	s.nativeWindowStats.commitBytes.Add(uint64(size))
	for _, n := range plan.names {
		if !n.piece.Deferred {
			if n.expected.ID != 0 && !n.piece.InPlace {
				s.canonicalRun(n.expected.ID).Clear(n.expected.ID)
			}
			s.catalogChanged(n.piece.Meta.Name)
		}
	}
	s.invalidateReadCache()
	unlock()
	unlock = func() {}
	s.nativeWindowStats.reservationNanos.Add(uint64(time.Since(started)))
	s.recordNativeReceipt(plan.receipt)
	s.nativeWindowStats.deferred.Add(uint64(plan.receipt.DeferredCount))
	s.recordNativeWindowPlan(plan.names)
	return s.nativeStep("direct-after-commit")
}

func (s *Store) reserveNativeWindowNames(ctx context.Context, names []string, epochs []uint64) (func(), []bool, error) {
	// All-or-nothing stripe acquisition is bounded, including for large ranges.
	deadline := time.Now().Add(25 * time.Millisecond)
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		if unlock, _, unchanged := s.acquireTransfer(names, true, epochs); unlock != nil {
			began := time.Now()
			reserved := s.releaseImportStripes(names, nil)
			s.nativeWindowStats.stripeNanos.Add(uint64(time.Since(began)))
			return reserved, unchanged, nil
		}
		if time.Now().After(deadline) {
			return nil, nil, s.nativeWindowRetry()
		}
		timer := time.NewTimer(time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *Store) nativeWindowRetry() error {
	s.nativeWindowStats.retries.Add(1)
	return ErrNativeWindowChanged
}

func nativeWindowAllocates(names []nativeWindowName) bool {
	return slices.ContainsFunc(names, func(n nativeWindowName) bool {
		return !n.piece.Deferred && !n.piece.InPlace
	})
}

func (s *Store) finishNativeWindowBatch(ctx context.Context, plan *nativeWindowPlan, allocating, shadow bool) ([]SidecarRecord, error) {
	b, receipt := plan.batch, &plan.receipt
	plan.newBytes = 0 // all remaining bytes are now charged to the batch itself
	var high uint64
	if allocating {
		var err error
		high, err = s.CatalogHighWatermark(ctx)
		if err != nil {
			return nil, err
		}
	}
	encode := s.encodeCatalog
	if shadow {
		encode = s.encodeCatalogValue
	}
	var sidecars []SidecarRecord
	for i := range plan.names {
		n := &plan.names[i]
		p := &n.piece
		m := Metadata(p.Meta)
		if n.expected.ID == 0 && !p.Deferred && s.pendingTransfer(m.Name) {
			p.Deferred = true
			p.Skipped = &NativeSkip{Ordinal: p.Position, Name: m.Name, Reason: "target catalog absent with pending writes"}
		}
		if p.Deferred {
			receipt.Skipped = append(receipt.Skipped, *p.Skipped)
			continue
		}
		if !p.InPlace {
			if high == math.MaxUint64 {
				return nil, ErrFormat
			}
			high++
			if receipt.FirstID == 0 {
				receipt.FirstID = high
			}
			receipt.ReservedIDs++
			m.ID = high
			if err := s.bindNativeWindowKeys(ctx, b, m, n.keys); err != nil {
				return nil, err
			}
		}
		encoded, err := encode(m)
		if err != nil {
			return nil, err
		}
		if err := b.Set(catalogKey(m.Name), encoded, nil); err != nil {
			return nil, err
		}
		if err := b.Set(revisionKey(m), revisionBytes(m), nil); err != nil {
			return nil, err
		}
		if err := plan.checkSize(0); err != nil {
			return nil, err
		}
		sidecars = append(sidecars, SidecarRecord{Name: m.Name, SidecarSummary: p.Summary})
		receipt.Copied[p.Position/8] |= 1 << uint(p.Position%8)
		receipt.CopiedCount++
		receipt.Mappings = append(receipt.Mappings, NativeMapping{Ordinal: p.Position, SourceID: n.origin.ID, SourceGeneration: n.origin.Generation, SourceRevision: n.origin.Revision, TargetID: m.ID, TargetGeneration: m.Generation, TargetRevision: m.Revision})
	}
	if receipt.ReservedIDs != 0 {
		if err := b.Set(sequenceKey(), uint64Bytes(high), nil); err != nil {
			return nil, err
		}
	}
	receipt.DeferredCount = receipt.Count - receipt.CopiedCount
	slices.SortFunc(receipt.Skipped, func(a, b NativeSkip) int { return a.Ordinal - b.Ordinal })
	slices.SortFunc(receipt.Mappings, func(a, b NativeMapping) int { return a.Ordinal - b.Ordinal })
	if err := receipt.Validate(); err != nil {
		return nil, err
	}
	data, err := json.Marshal(receipt)
	if err != nil {
		return nil, err
	}
	if err := b.Set(nativeReceiptKey(receipt.Identity), data, nil); err != nil {
		return nil, err
	}
	return sidecars, plan.checkSize(0)
}

func (s *Store) bindNativeWindowKeys(ctx context.Context, b *pebble.Batch, m Metadata, records []RelayoutKV) error {
	if m.Continuation {
		kv := s.newContinuationIO(ctx, s.db, b, m)
		for _, entry := range records {
			if err := kv.Set(entry.Key, entry.Value); err != nil {
				return err
			}
		}
		return nil
	}
	prefix := chunkPrefix(m.ID, m.Generation)
	for _, entry := range records {
		if err := b.Set(append(prefix, entry.Key...), entry.Value, nil); err != nil {
			return err
		}
	}
	return nil
}
