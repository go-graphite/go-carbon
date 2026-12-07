package downsize

import (
	"bufio"
	"context"
	"sync"
)

type readyPolicyBatch struct {
	names    []string
	target   map[string]readyPolicy
	sources  []map[string]readyPolicy
	excluded map[string]bool
	err      error
}

func readReadyPolicyBatch(ctx context.Context, o syncOptions, b syncReadyBackend, names []string) (batch readyPolicyBatch) {
	batch.names = names
	batch.target, batch.err = b.Policies(ctx, o.to, names)
	if batch.err != nil {
		return batch
	}
	var absent []string
	for _, name := range names {
		if _, ok := batch.target[name]; !ok {
			absent = append(absent, name)
		}
	}
	batch.excluded, batch.err = expectedAbsent(ctx, b, o, absent)
	if batch.err != nil {
		return batch
	}
	batch.sources = make([]map[string]readyPolicy, len(o.from))
	for i, source := range o.from {
		batch.sources[i], batch.err = b.Policies(ctx, source, names)
		if batch.err != nil {
			return batch
		}
	}
	return batch
}

// Read independent catalog batches with a bounded lookahead. Apply results
// in catalog order so mismatch limits, samples and report updates are stable.
func walkReadyPolicies(ctx context.Context, o syncOptions, b syncReadyBackend, scan *bufio.Scanner, include func(string, uint64) bool, apply func(readyPolicyBatch)) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	const maxPolicyBatches = 16
	pending := make([]chan readyPolicyBatch, min(max(o.verifyConcurrency(), 1), maxPolicyBatches))
	next := 0
	consume := func(result <-chan readyPolicyBatch) error {
		select {
		case batch := <-result:
			if batch.err != nil {
				return batch.err
			}
			apply(batch)
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	submit := func(names []string) error {
		if result := pending[next]; result != nil {
			if err := consume(result); err != nil {
				return err
			}
		}
		result := make(chan readyPolicyBatch, 1)
		workers.Go(func() { result <- readReadyPolicyBatch(ctx, o, b, names) })
		pending[next] = result
		next = (next + 1) % len(pending)
		return nil
	}
	var names []string
	for scan.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		name, mask, _, err := parseUnionLine(scan.Text())
		if err != nil {
			return err
		}
		if include(name, mask) {
			names = append(names, name)
			if len(names) >= o.batch {
				if err := submit(names); err != nil {
					return err
				}
				names = nil
			}
		}
	}
	if err := scan.Err(); err != nil {
		return err
	}
	if len(names) != 0 {
		if err := submit(names); err != nil {
			return err
		}
	}
	for i := range pending {
		if result := pending[(next+i)%len(pending)]; result != nil {
			if err := consume(result); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}
