package main

import (
	"context"
	"fmt"
	"log"
	"math"
	"os"
	"strings"
	"time"

	"golang.org/x/sync/semaphore"
)

const (
	// A 40m settle holds every point that the first read could not see yet.
	// 32M points (32 B each, ~1 GiB) keep 13k points/s in flight over 40m;
	// 1M capped the replay at ~417 points/s once most points needed the settle.
	maxDeferredBatches = 65536
	maxDeferredPoints  = 32_000_000
)

type deferredBatch struct {
	seq        int
	points     []point
	ready      time.Time
	pointCount int64 // reservation for the original backing array
	resent     int   // prefix of points that were sent again
}

// The scan can continue while storage catches up. The confirmation queue owns
// only the unresolved points, and both its batch count and point count are bounded.
type deferredConfirmations struct {
	queue  chan deferredBatch
	slots  chan struct{}
	limit  *semaphore.Weighted
	done   chan struct{}
	engine *engine
}

func (e *engine) writeAndCheck(ctx context.Context, pts []point) (_ []point, err error) {
	ctx, cancel := context.WithTimeout(ctx, e.cfg.confirmTimeout)
	defer cancel()
	e.stats.submitted.Add(int64(len(pts)))
	defer func() {
		if err != nil {
			err = e.confirmationError(err)
		}
	}()
	if err := e.out.write(ctx, pts); err != nil {
		return nil, err
	}
	if err := waitConfirmation(ctx, e.cfg.confirmDelay); err != nil {
		return nil, err
	}
	return e.readConfirmation(ctx, pts, false)
}

func (e *engine) startDeferredConfirmations(ctx context.Context, stopWith func(error)) *deferredConfirmations {
	d := &deferredConfirmations{
		queue:  make(chan deferredBatch, maxDeferredBatches),
		slots:  make(chan struct{}, maxDeferredBatches),
		limit:  semaphore.NewWeighted(maxDeferredPoints),
		done:   make(chan struct{}),
		engine: e,
	}
	finish := func(batch deferredBatch, err error) {
		if ctx.Err() == nil {
			if err != nil {
				e.stats.failedBatches.Add(1)
				stopWith(e.confirmationError(err))
			} else {
				e.ckpt.done(batch.seq)
			}
		}
		d.release(batch.pointCount)
	}
	// Waiting for resends to settle must not delay the first settled reads.
	// Both queues share the original batch and point reservations.
	resends := make(chan deferredBatch, maxDeferredBatches)
	go func() {
		defer close(resends)
		for batch := range d.queue {
			err := d.check(ctx, &batch)
			if err == nil && batch.resent > 0 {
				resends <- batch
				continue
			}
			finish(batch, err)
		}
	}()
	go func() {
		defer close(d.done)
		for batch := range resends {
			finish(batch, d.checkResend(ctx, batch))
		}
	}()
	return d
}

func (d *deferredConfirmations) submit(ctx context.Context, seq int, points []point, settle time.Duration) error {
	count := int64(len(points))
	if count > maxDeferredPoints {
		return fmt.Errorf("batch %d has %d unconfirmed points, over the %d-point settlement capacity", seq, count, maxDeferredPoints)
	}
	ready := time.Now().Add(settle)
	select {
	case d.slots <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := d.limit.Acquire(ctx, count); err != nil {
		<-d.slots
		return err
	}
	d.engine.stats.deferredPoints.Add(count)
	select {
	case d.queue <- deferredBatch{seq: seq, points: points, ready: ready, pointCount: count}:
		return nil
	case <-ctx.Done():
		d.release(count)
		return ctx.Err()
	}
}

func (d *deferredConfirmations) release(count int64) {
	d.engine.stats.deferredPoints.Add(-count)
	d.limit.Release(count)
	<-d.slots
}

func (d *deferredConfirmations) read(ctx context.Context, batch deferredBatch) (map[string]series, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := waitConfirmation(ctx, time.Until(batch.ready)); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, d.engine.cfg.confirmTimeout)
	defer cancel()
	return d.engine.fetchConfirmation(ctx, batch.points)
}

func (d *deferredConfirmations) check(ctx context.Context, batch *deferredBatch) error {
	e := d.engine
	got, err := d.read(ctx, *batch)
	if err != nil {
		return err
	}
	missing, err := d.setAsideAbsent(batch.seq, e.keepUnconfirmed(batch.points, got, true), got)
	if err != nil || len(missing) == 0 {
		return err
	}
	// Put missing values first. Keep unequal values for the second read,
	// but never write over a value the target already has.
	resent := 0
	names := make(map[string]struct{})
	for i, p := range missing {
		if v, ok := got[p.name].at(p.ts); !ok || math.IsNaN(v) {
			missing[resent], missing[i] = p, missing[resent]
			resent++
			names[p.name] = struct{}{}
		}
	}
	if resent == 0 {
		return fmt.Errorf("batch %d still has %d unconfirmed points after %s of writeout allowance",
			batch.seq, len(missing), e.cfg.confirmSettle)
	}
	ctx, cancel := context.WithTimeout(ctx, e.cfg.confirmTimeout)
	defer cancel()
	if err := e.out.write(ctx, missing[:resent]); err != nil {
		return fmt.Errorf("batch %d resend after settle: %w", batch.seq, err)
	}
	batch.points = missing
	batch.resent = resent
	batch.ready = time.Now().Add(e.cfg.confirmSettle)
	e.stats.resentAfterSettle.Add(int64(resent))
	log.Printf("batch %d: resent %d points of %d names missing after settle", batch.seq, resent, len(names))
	return nil
}

func (d *deferredConfirmations) checkResend(ctx context.Context, batch deferredBatch) error {
	got, err := d.read(ctx, batch)
	if err != nil {
		return err
	}
	e := d.engine
	resentMissing := e.keepUnconfirmed(batch.points[:batch.resent], got, true)
	e.stats.confirmedAfterResend.Add(int64(batch.resent - len(resentMissing)))
	otherMissing := e.keepUnconfirmed(batch.points[batch.resent:], got, true)
	if missing := len(resentMissing) + len(otherMissing); missing != 0 {
		return fmt.Errorf("batch %d still has %d unconfirmed points after resend and %s of writeout allowance",
			batch.seq, missing, e.cfg.confirmSettle)
	}
	return nil
}

func (d *deferredConfirmations) wait() {
	if pending := d.engine.stats.deferredPoints.Load(); pending > 0 {
		log.Printf("waiting for exact confirmation of %d points after writeout", pending)
	}
	close(d.queue)
	<-d.done
}

// setAsideAbsent records points whose name is still absent from the target
// after the settle. This can happen when a full namespace quota refuses new
// names. The list is kept beside the checkpoint for review. Points of known
// names must still match exactly.
func (d *deferredConfirmations) setAsideAbsent(seq int, missing []point, got map[string]series) ([]point, error) {
	var counts map[string]int
	kept := missing[:0]
	for _, p := range missing {
		if _, known := got[p.name]; !known {
			if counts == nil {
				counts = make(map[string]int)
			}
			counts[p.name]++
			continue
		}
		kept = append(kept, p)
	}
	if len(counts) == 0 {
		return kept, nil
	}
	path := d.engine.cfg.checkpoint + ".absent-names"
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, fmt.Errorf("record absent names: %w", err)
	}
	var b strings.Builder
	points := 0
	for name, n := range counts {
		fmt.Fprintf(&b, "%s\t%d\n", name, n)
		points += n
	}
	if _, err := f.WriteString(b.String()); err != nil {
		f.Close()
		return nil, fmt.Errorf("record absent names: %w", err)
	}
	if err := f.Close(); err != nil {
		return nil, fmt.Errorf("record absent names: %w", err)
	}
	d.engine.stats.absentNames.Add(int64(len(counts)))
	d.engine.stats.absentPoints.Add(int64(points))
	log.Printf("batch %d: %d points of %d names absent on the target after %s (possible new-name quota drops); listed in %s",
		seq, points, len(counts), d.engine.cfg.confirmSettle, path)
	return kept, nil
}
