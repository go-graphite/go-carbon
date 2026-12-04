package downsize

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// scanChangedScope pipelines metadata reads while comparing frontier records in
// catalog order. Admission covers reading, queued, active and completed batches:
// a slow first batch cannot accumulate an unbounded out-of-order result set.
// This is an observation of a completed phase, not a new durable phase cursor.
func (s *syncer) scanChangedScope(ctx context.Context) ([]string, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	var wg sync.WaitGroup
	defer func() {
		cancel(nil)
		wg.Wait() // no reader or proof call may outlive the frontier
	}()
	type batch struct {
		names  []string
		ids    []int64
		proofs chan []syncProof
	}
	streams := max(1, s.o.verifyConcurrency())
	inflight := make(chan struct{}, 2*streams)
	jobs := make(chan *batch)
	ordered := make(chan *batch, 2*streams)
	source := s.unionSource()
	var scanned, changed atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer source.close()
		defer close(jobs)
		defer close(ordered)
		for {
			select {
			case inflight <- struct{}{}:
			case <-ctx.Done():
				return
			}
			jb := &batch{proofs: make(chan []syncProof, 1)}
			for len(jb.names) < max(1, s.o.batch) {
				if ctx.Err() != nil {
					return
				}
				name, mask, err := source.next()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					cancel(err)
					return
				}
				if !s.ownsSyncName(name, mask) {
					scanned.Add(1)
					continue
				}
				jb.names = append(jb.names, name)
				jb.ids = append(jb.ids, source.id())
			}
			if len(jb.names) == 0 {
				return
			}
			select {
			case ordered <- jb:
			case <-ctx.Done():
				return
			}
			select {
			case jobs <- jb:
			case <-ctx.Done():
				return
			}
		}
	}()
	for range streams {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for jb := range jobs {
				if ctx.Err() != nil {
					return
				}
				stamps, err := s.proofStamps(ctx, jb.names)
				if err != nil {
					cancel(err)
					return
				}
				jb.proofs <- stamps // buffered: cancellation never strands a sender
			}
		}()
	}
	started := time.Now()
	var selected []string
	report := func(complete bool) {
		names := scanned.Load()
		event("sync_scope_rescan_progress", map[string]any{
			"phase": s.resume.Phase, "names_scanned": names, "total": source.total,
			"names_per_second": float64(names) / time.Since(started).Seconds(),
			"streams":          streams, "changed": changed.Load(), "complete": complete,
		})
	}
	report(false)
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				report(false)
			}
		}
	}()
	next := (<-chan *batch)(ordered)
	var current *batch
	var proofs <-chan []syncProof
	for {
		select {
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		case jb, ok := <-next:
			if !ok {
				if err := context.Cause(ctx); err != nil {
					return nil, err
				}
				cancel(nil)
				wg.Wait() // publish completion after the last periodic event
				report(true)
				return selected, nil
			}
			current, proofs, next = jb, jb.proofs, nil
		case stamps := <-proofs:
			for i, name := range current.names {
				var record [32]byte
				if _, err := s.frontier.file.ReadAt(record[:], current.ids[i]*32); err != nil && !errors.Is(err, io.EOF) {
					return nil, err
				}
				if stamps[i] == (syncProof{}) || record != s.frontier.record(name, stamps[i]) {
					selected = append(selected, name)
				}
			}
			changed.Store(int64(len(selected)))
			scanned.Add(int64(len(current.names)))
			<-inflight
			current, proofs, next = nil, nil, ordered
		}
	}
}
