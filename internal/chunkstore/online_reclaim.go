package chunkstore

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/cockroachdb/pebble"
)

// OnlineReclaimOptions bounds each cooperative maintenance step. The client
// drives steps; losing the client leaves a durable cursor and no background job.
type OnlineReclaimOptions struct {
	UnreferencedOptions
	MaxIDs         uint64 // maximum ID span per range deletion (default: entire fence)
	MaxBytes       uint64 // estimated bytes per tombstone (default 1TiB)
	BytesPerSecond uint64 // estimated input bytes; start defaults to 32MiB/s, set-rate accepts 0 (unpaced)
	L0Threshold    int64  // pause at this many L0 sublevels (default 12)
}

// OnlineReclaimRateOptions patches only admission limits. Nil retains the saved
// value; an explicit zero BytesPerSecond disables pacing. Write stalls always
// pause immediately, independently of these limits.
type OnlineReclaimRateOptions struct {
	MaxIDs         *uint64 `json:",omitempty"`
	MaxBytes       *uint64 `json:",omitempty"`
	BytesPerSecond *uint64 `json:",omitempty"`
	L0Threshold    *int64  `json:",omitempty"`
}

// SetOnlineReclaimRate checkpoints new limits between bounded steps, without
// advancing or resuming the job. The fence, cursor and apply mode are immutable.
func (s *Store) SetOnlineReclaimRate(ctx context.Context, rate OnlineReclaimRateOptions) (OnlineReclaimStatus, error) {
	if !s.onlineReclaim.run.TryLock() {
		return OnlineReclaimStatus{}, ErrConflict
	}
	defer s.onlineReclaim.run.Unlock()
	_, finish, err := s.beginRead(ctx)
	if err != nil {
		return OnlineReclaimStatus{}, err
	}
	defer finish()
	st, err := s.OnlineReclaimStatus()
	if err != nil {
		return st, err
	}
	if s.readOnly {
		return st, ErrReadOnly
	}
	if st.State != "running" && st.State != "paused" && st.State != "canceled" {
		return st, errors.New("no unfinished reclaim job")
	}
	opt := st.Options
	if rate.MaxIDs != nil {
		if *rate.MaxIDs == 0 {
			return st, errors.New("MaxIDs must be positive")
		}
		opt.MaxIDs = *rate.MaxIDs
	}
	if rate.MaxBytes != nil {
		if *rate.MaxBytes == 0 {
			return st, errors.New("MaxBytes must be positive")
		}
		opt.MaxBytes = *rate.MaxBytes
	}
	if rate.BytesPerSecond != nil {
		opt.BytesPerSecond = *rate.BytesPerSecond
	}
	if rate.L0Threshold != nil {
		if *rate.L0Threshold == 0 {
			return st, errors.New("L0Threshold must be positive")
		}
		opt.L0Threshold = *rate.L0Threshold
	}
	// Validate bounds using the start validator, but retain an explicit zero
	// rate rather than replacing it with the start default.
	if _, err = normalizeOnlineReclaim(opt); err != nil {
		return st, err
	}
	st.Options = opt
	return st, s.saveOnlineReclaim(st, nil)
}

// OnlineReclaimStatus is the durable cursor and most recent job's progress.
// SweptIDs counts ID/key-space pairs, including IDs without keys.
type OnlineReclaimStatus struct {
	Options                                 OnlineReclaimOptions
	State                                   string // idle, running, paused, canceled, done
	Watermark                               uint64
	Space                                   int
	NextID                                  uint64
	Buckets                                 []uint32
	SweptIDs, RangesDeleted, EstimatedBytes uint64
	DiskBefore, DiskAfter, ReclaimedBytes   uint64
	PendingLower, PendingUpper              []byte `json:",omitempty"`
	Error                                   string `json:",omitempty"`
}

type onlineReclaimState struct {
	run     sync.Mutex
	mu      sync.Mutex
	status  *OnlineReclaimStatus
	live    idBits
	cancel  context.CancelFunc
	flushed <-chan struct{} // pending flush, retained across request cancellation
}

var onlineReclaimKey = []byte("MAINTENANCE/unreferenced-v1")

// protectUnpublishedIDs is called under the allocator mutex, before returning
// a reservation. File staging and ordinary transfer imports keep reservations
// in memory. Combine preparation can hold non-contiguous reservations beyond
// an intent's FirstID+ReservedIDs envelope. Keeping this conservative
// lower bound for the process lifetime avoids holding ingestion locks or
// retaining a potentially unbounded registry of individual reservations.
func (s *Store) protectUnpublishedIDs(first uint64) {
	if s.unreferencedPendingFrom == 0 || first < s.unreferencedPendingFrom {
		s.unreferencedPendingFrom = first
	}
}

func (s *Store) loadOnlineReclaim() (OnlineReclaimStatus, error) {
	if s.onlineReclaim.status != nil {
		return *s.onlineReclaim.status, nil
	}
	var st OnlineReclaimStatus
	b, c, err := s.db.Get(onlineReclaimKey)
	if errors.Is(err, pebble.ErrNotFound) {
		st.State = "idle"
		return st, nil
	}
	if err != nil {
		return st, err
	}
	defer c.Close()
	err = json.Unmarshal(b, &st)
	if err == nil {
		s.onlineReclaim.status = &st
	}
	return st, err
}

// OnlineReclaimStatus returns the last checkpoint, including after a restart.
func (s *Store) OnlineReclaimStatus() (OnlineReclaimStatus, error) {
	s.onlineReclaim.mu.Lock()
	defer s.onlineReclaim.mu.Unlock()
	st, err := s.loadOnlineReclaim()
	// Do not expose mutable backing arrays to callers.
	st.Buckets = append([]uint32(nil), st.Buckets...)
	st.PendingLower = bytes.Clone(st.PendingLower)
	st.PendingUpper = bytes.Clone(st.PendingUpper)
	return st, err
}

func (s *Store) saveOnlineReclaim(st OnlineReclaimStatus, batch *pebble.Batch) error {
	data, err := json.Marshal(st)
	if err != nil {
		return err
	}
	if batch == nil {
		err = s.db.Set(onlineReclaimKey, data, pebble.Sync)
	} else {
		err = batch.Set(onlineReclaimKey, data, nil)
		if err == nil {
			err = batch.Commit(pebble.Sync)
		}
	}
	if err == nil {
		s.onlineReclaim.mu.Lock()
		s.onlineReclaim.status = &st
		s.onlineReclaim.mu.Unlock()
	}
	return err
}

// onlineReclaimContext registers cancellation while run is held.
func (s *Store) onlineReclaimContext(ctx context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(ctx)
	s.onlineReclaim.mu.Lock()
	s.onlineReclaim.cancel = cancel
	s.onlineReclaim.mu.Unlock()
	return ctx, func() { cancel(); s.onlineReclaim.mu.Lock(); s.onlineReclaim.cancel = nil; s.onlineReclaim.mu.Unlock() }
}

func normalizeOnlineReclaim(opt OnlineReclaimOptions) (OnlineReclaimOptions, error) {
	if opt.From == 0 {
		opt.From = 1
	}
	if opt.MinRunIDs == 0 {
		opt.MinRunIDs = 1
	}
	if opt.MaxIDs == 0 {
		opt.MaxIDs = maxUnreferencedFence
	}
	if opt.MaxBytes == 0 {
		opt.MaxBytes = 1 << 40
	}
	if opt.BytesPerSecond == 0 {
		opt.BytesPerSecond = 32 << 20
	}
	if opt.L0Threshold == 0 {
		opt.L0Threshold = 12
	}
	if opt.MaxIDs > maxUnreferencedFence || opt.MaxBytes > 1<<40 || opt.BytesPerSecond > 1<<40 || opt.L0Threshold < 1 || opt.L0Threshold > 1000 || opt.CountKeys {
		return opt, errors.New("invalid online limits (count-keys is offline only)")
	}
	return opt, nil
}

// onlineLive captures the allocator watermark and consistent durable references.
// Allocations after the snapshot exceed the fence. Earlier unpublished import
// reservations are protected by the process-lifetime allocation floor.
// The snapshot is released BEFORE deleting/compacting so it cannot pin orphans.
func (s *Store) onlineLive(ctx context.Context, opt OnlineReclaimOptions) (idBits, uint64, []uint32, error) {
	s.mu.Lock()
	snap := s.db.NewSnapshot()
	pending := s.unreferencedPendingFrom
	high, err := readWatermark(snap)
	s.mu.Unlock()
	defer snap.Close()
	if err != nil {
		return nil, 0, nil, err
	}
	if opt.Below == 0 || opt.Below > maxUnreferencedFence || opt.From >= opt.Below || high < opt.Margin || opt.Below > high-opt.Margin {
		return nil, high, nil, fmt.Errorf("invalid fence %d: allocator watermark %d, margin %d", opt.Below, high, opt.Margin)
	}
	live := make(idBits, (opt.Below+63)/64)
	if err = collectReferences(ctx, snap, live, opt.From, opt.Below, map[string]uint64{}); err != nil {
		return nil, high, nil, err
	}
	if pending != 0 {
		for id := max(pending, opt.From); id < opt.Below; {
			if err = ctx.Err(); err != nil {
				return nil, high, nil, err
			}
			if id%64 == 0 && opt.Below-id >= 64 {
				live[id/64] = math.MaxUint64
				id += 64
			} else {
				live.set(id)
				id++
			}
		}
	}
	it, err := snap.NewIter(nil)
	if err != nil {
		return nil, high, nil, err
	}
	buckets, err := timeBuckets(it)
	return live, high, buckets, errors.Join(err, it.Close())
}

// StartOnlineReclaim initializes a new job. It never replaces an unfinished job;
// cancel first, or resume its existing cursor with OnlineReclaimStep.
func (s *Store) StartOnlineReclaim(ctx context.Context, opt OnlineReclaimOptions) (OnlineReclaimStatus, error) {
	if !s.onlineReclaim.run.TryLock() {
		return OnlineReclaimStatus{}, ErrConflict
	}
	defer s.onlineReclaim.run.Unlock()
	ctx, finish, err := s.beginRead(ctx)
	if err != nil {
		return OnlineReclaimStatus{}, err
	}
	defer finish()
	ctx, cancel := s.onlineReclaimContext(ctx)
	defer cancel()
	if s.readOnly {
		return OnlineReclaimStatus{}, ErrReadOnly
	}
	st, err := s.OnlineReclaimStatus()
	if err != nil {
		return st, err
	}
	if st.State == "running" || st.State == "paused" || len(st.PendingLower) > 0 {
		return st, ErrConflict
	}
	opt, err = normalizeOnlineReclaim(opt)
	if err != nil {
		return st, err
	}
	live, high, buckets, err := s.onlineLive(ctx, opt)
	if err != nil {
		return st, err
	}
	st = OnlineReclaimStatus{Options: opt, State: "running", Watermark: high, NextID: opt.From, Buckets: buckets, DiskBefore: uint64(s.db.Metrics().DiskSpaceUsage())}
	s.onlineReclaim.live = live
	return st, s.saveOnlineReclaim(st, nil)
}

// CancelOnlineReclaim cancels an active rate wait or prevents the next step.
// A pending flush wait is cancelable; Pebble owns any already submitted I/O.
func (s *Store) CancelOnlineReclaim() (OnlineReclaimStatus, error) {
	s.onlineReclaim.mu.Lock()
	if s.onlineReclaim.cancel != nil {
		s.onlineReclaim.cancel()
	}
	s.onlineReclaim.mu.Unlock()
	s.onlineReclaim.run.Lock()
	defer s.onlineReclaim.run.Unlock()
	st, err := s.OnlineReclaimStatus()
	if err != nil {
		return st, err
	}
	if st.State != "idle" && st.State != "done" {
		st.State = "canceled"
		err = s.saveOnlineReclaim(st, nil)
	}
	return st, err
}

func (s *Store) reclaimPressure(limit int64) bool {
	s.stallMu.Lock()
	stalled := !s.stallSince.IsZero()
	s.stallMu.Unlock()
	return stalled || onlineReclaimPressure(s.db.Metrics(), limit)
}

func onlineReclaimPressure(m *pebble.Metrics, limit int64) bool {
	// Do not admit more tombstones while normal compaction is falling behind.
	// Scale with the store, with a 1GiB floor and a 64GiB ceiling.
	debtLimit := max(uint64(1<<30), min(uint64(64<<30), uint64(max(0, m.DiskSpaceUsage()))/20))
	return int64(m.Levels[0].Sublevels) >= limit || m.Compact.EstimatedDebt >= debtLimit
}

// OnlineReclaimStep performs at most one bounded range deletion or flush.
// Tombstone, cursor and pending flush span are one synced transaction. The next
// step flushes it to expose delete-only hints, without forcing a manual rewrite.
// Pending spans written by older versions have the same safe flush obligation.
func (s *Store) OnlineReclaimStep(ctx context.Context, resume bool) (st OnlineReclaimStatus, err error) {
	if !s.onlineReclaim.run.TryLock() {
		return st, ErrConflict
	}
	defer s.onlineReclaim.run.Unlock()
	ctx, finish, err := s.beginRead(ctx)
	if err != nil {
		return st, err
	}
	defer finish()
	ctx, cancel := s.onlineReclaimContext(ctx)
	defer cancel()
	st, err = s.OnlineReclaimStatus()
	if err != nil {
		return st, err
	}
	if st.State == "idle" || st.State == "done" {
		return st, nil
	}
	if st.State == "canceled" && !resume {
		return st, errors.New("job canceled; explicitly resume or start a new job")
	}
	if s.readOnly {
		return st, ErrReadOnly
	}
	st.State = "running"
	st.Error = ""
	// Physical cleanup is asynchronous. Refresh net disk observations on every
	// request, including pending flush and pressure-pause checkpoints.
	st.DiskAfter = uint64(s.db.Metrics().DiskSpaceUsage())
	st.ReclaimedBytes = 0
	if st.DiskBefore > st.DiskAfter {
		st.ReclaimedBytes = st.DiskBefore - st.DiskAfter
	}
	defer func() {
		if err != nil {
			// Keep the last synced cursor on failure; a failed deletion must not
			// publish the speculative next cursor from this step.
			if saved, loadErr := s.OnlineReclaimStatus(); loadErr == nil {
				st = saved
			}
			st.Error = err.Error()
			if errors.Is(err, context.Canceled) {
				st.State = "canceled"
			}
			_ = s.saveOnlineReclaim(st, nil)
		}
	}()
	if s.reclaimPressure(st.Options.L0Threshold) {
		st.State = "paused"
		return st, s.saveOnlineReclaim(st, nil)
	}
	if len(st.PendingLower) > 0 {
		if s.onlineReclaim.flushed == nil {
			s.onlineReclaim.flushed, err = s.db.AsyncFlush()
			if err != nil {
				return st, err
			}
		}
		select {
		case <-ctx.Done():
			return st, ctx.Err()
		case <-s.onlineReclaim.flushed:
		}
		s.onlineReclaim.flushed = nil
		st.PendingLower = nil
		st.PendingUpper = nil
		return st, s.saveOnlineReclaim(st, nil)
	}
	if s.onlineReclaim.live == nil {
		s.onlineReclaim.live, _, _, err = s.onlineLive(ctx, st.Options)
		if err != nil {
			return st, err
		}
	}
	live := s.onlineReclaim.live
	spaces := unreferencedSpaces(st.Buckets)
	opt := st.Options
	started := time.Now()
	for work := 0; work < 1024 && st.Space < len(spaces); work++ {
		if err = ctx.Err(); err != nil {
			return st, err
		}
		prefix := spaces[st.Space].prefix
		key := func(id uint64) []byte { return binary.BigEndian.AppendUint64(bytes.Clone(prefix), id) }
		old := st.NextID
		if old >= opt.Below {
			st.Space++
			st.NextID = opt.From
			continue
		}
		id := live.nextClear(old, opt.Below)
		if id == opt.Below {
			st.SweptIDs += id - old
			st.NextID = id
			continue
		}
		it, e := s.db.NewIter(&pebble.IterOptions{LowerBound: key(id), UpperBound: key(opt.Below)})
		if e != nil {
			return st, e
		}
		found := it.First()
		if found {
			k := it.Key()
			if len(k) < len(prefix)+8 {
				_ = it.Close()
				return st, ErrFormat
			}
			id = binary.BigEndian.Uint64(k[len(prefix):])
		}
		e = errors.Join(it.Error(), it.Close())
		if e != nil {
			return st, e
		}
		if !found {
			st.SweptIDs += opt.Below - old
			st.NextID = opt.Below
			continue
		}
		if live.has(id) {
			st.NextID = live.nextClear(id, opt.Below)
			st.SweptIDs += st.NextID - old
			continue
		}
		runEnd := live.nextSet(id+1, opt.Below)
		if runEnd-live.prevSet(id, opt.From) < opt.MinRunIDs {
			st.NextID = runEnd
			st.SweptIDs += runEnd - old
			continue
		}
		end := min(runEnd, id+opt.MaxIDs)
		size, e := s.db.EstimateDiskUsage(key(id), key(end))
		if e != nil {
			return st, e
		}
		// Keep rate-limited requests short enough for set-rate to acquire run.
		// Unpaced jobs use the full run/explicit bounds; pressure still gates
		// both tombstone publication and the subsequent flush.
		byteLimit := opt.MaxBytes
		if opt.BytesPerSecond > 0 {
			byteLimit = min(byteLimit, opt.BytesPerSecond)
		}
		for size > byteLimit && end > id+1 {
			end = id + (end-id)/2
			size, e = s.db.EstimateDiskUsage(key(id), key(end))
			if e != nil {
				return st, e
			}
		}
		// Pace before publishing; the wait is cancelable. One oversized ID is the
		// minimum unit, and is reported as such by EstimatedBytes.
		var wait time.Duration
		if opt.BytesPerSecond > 0 {
			wait = time.Duration(float64(size)/float64(opt.BytesPerSecond)*float64(time.Second)) - time.Since(started)
		}
		if wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return st, ctx.Err()
			case <-timer.C:
			}
		}
		if s.reclaimPressure(opt.L0Threshold) {
			st.State = "paused"
			return st, s.saveOnlineReclaim(st, nil)
		}
		st.NextID = end
		st.SweptIDs += end - old
		st.EstimatedBytes += size
		if opt.Apply {
			st.RangesDeleted++
			st.PendingLower = key(id)
			st.PendingUpper = key(end)
			b := s.db.NewBatch()
			e = b.DeleteRange(st.PendingLower, st.PendingUpper, nil)
			if e == nil {
				e = s.saveOnlineReclaim(st, b)
			}
			e = errors.Join(e, b.Close())
			if e != nil {
				return st, e
			}
			s.invalidateReadCache()
			return st, nil
		}
		st.DiskAfter = uint64(s.db.Metrics().DiskSpaceUsage())
		st.ReclaimedBytes = 0
		if st.DiskBefore > st.DiskAfter {
			st.ReclaimedBytes = st.DiskBefore - st.DiskAfter
		}
		return st, s.saveOnlineReclaim(st, nil)
	}
	if st.Space >= len(spaces) {
		st.State = "done"
		s.onlineReclaim.live = nil
	}
	st.DiskAfter = uint64(s.db.Metrics().DiskSpaceUsage())
	st.ReclaimedBytes = 0
	if st.DiskBefore > st.DiskAfter {
		st.ReclaimedBytes = st.DiskBefore - st.DiskAfter
	}
	return st, s.saveOnlineReclaim(st, nil)
}

// OnlineReclaimTelemetry returns an in-memory observation without storage I/O.
func (s *Store) OnlineReclaimTelemetry() OnlineReclaimStatus {
	s.onlineReclaim.mu.Lock()
	defer s.onlineReclaim.mu.Unlock()
	if s.onlineReclaim.status == nil {
		return OnlineReclaimStatus{State: "idle"}
	}
	st := *s.onlineReclaim.status
	st.Buckets = nil
	st.PendingLower = nil
	st.PendingUpper = nil
	return st
}
