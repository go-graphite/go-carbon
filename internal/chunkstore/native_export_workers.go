package chunkstore

import (
	"context"
	"errors"
	"io"
	"sync"
)

const nativeExportReorderBytes = 64 << 20

// Exhausting a speculative slot is internal to the donor. The writer retries
// that ordinal with the serial limits so this can never become a wire skip.
var errNativeExportBudget = errors.New("native export preparation budget exhausted")

type nativeExportBudget struct{ remaining int64 }

func (b *nativeExportBudget) charge(bytes int64) error {
	if b == nil {
		return nil
	}
	b.remaining -= bytes
	if b.remaining < 0 {
		return errNativeExportBudget
	}
	return nil
}

// Preserve the window codec's iterator, range and revision interfaces. Charges
// cover retained reads as well as the decoded points and owner selection they
// may produce. Repeated reads are charged again so fallbacks stay conservative.
type nativeExportContinuationIO struct {
	*continuationIO
	budget *nativeExportBudget
}

func (c *nativeExportContinuationIO) charge(key, value []byte) error {
	n := int64(2*(len(key)+len(value)) + 256)
	if isContinuationBucketSuffix(key) {
		key = key[5:]
	}
	if len(key) == 20 && key[0] == 'f' {
		switch key[9] {
		case 'p':
			n += 128 * 192
		case 'c', 'r':
			points := 128
			if len(value) != 0 && value[0] >= 3 {
				_, _, count, err := sealedHeaderFields(value)
				if err == nil {
					points = count
				}
			}
			n += int64(points) * 192
		}
	}
	return c.budget.charge(n)
}

func (c *nativeExportContinuationIO) Get(key []byte) ([]byte, error) {
	value, err := c.continuationIO.Get(key)
	if err != nil {
		return nil, err
	}
	if err := c.charge(key, value); err != nil {
		return nil, err
	}
	return value, nil
}

func (c *nativeExportContinuationIO) Probe(key []byte) ([]byte, error) {
	value, err := c.continuationIO.Probe(key)
	if err != nil {
		return nil, err
	}
	if err := c.charge(key, value); err != nil {
		return nil, err
	}
	return value, nil
}

func (c *nativeExportContinuationIO) visit(visit func([]byte, []byte) error) func([]byte, []byte) error {
	return func(key, value []byte) error {
		if err := c.charge(key, value); err != nil {
			return err
		}
		return visit(key, value)
	}
}

func (c *nativeExportContinuationIO) Visit(prefix []byte, visit func([]byte, []byte) error) error {
	return c.continuationIO.Visit(prefix, c.visit(visit))
}

func (c *nativeExportContinuationIO) VisitRange(start, end []byte, visit func([]byte, []byte) error) error {
	return c.continuationIO.VisitRange(start, end, c.visit(visit))
}

type nativeExportRecordMemory struct {
	*nativeRecordMemory
	budget *nativeExportBudget
}

func (m *nativeExportRecordMemory) Set(k, v []byte) error {
	// The map and final record both retain the key, plus one value copy and
	// space for growing the map and result slice.
	if err := m.budget.charge(int64(2*(len(k)+len(v)) + 192)); err != nil {
		return err
	}
	return m.nativeRecordMemory.Set(k, v)
}

type nativeExportReader struct {
	store         *Store
	walk, measure transferReader
}

func (s *NativeSource) exportReader() nativeExportReader {
	return nativeExportReader{
		store:   s.store,
		walk:    transferReader{reader: s.view, ordered: true, native: true, export: &s.store.transferExport},
		measure: transferReader{reader: s.view, ordered: true, native: true},
	}
}

func (r *nativeExportReader) close() {
	r.measure.close()
	r.walk.close()
}

func (r *nativeExportReader) prepare(ctx context.Context, m Metadata, window *NativeWindow, budget *nativeExportBudget) (TransferMetric, error) {
	if m.ID == 0 {
		return TransferMetric{Config: m.MetricConfig, Version: TransferVersion{Name: m.Name}}, nil
	}
	size := nativeSize(m.MetricConfig)
	if err := budget.charge(2 * size.Bytes); err != nil {
		return TransferMetric{}, err
	}
	if window != nil && !size.exceedsLimit() {
		return r.store.nativeWindowTransfer(ctx, r.walk.reader, m, *window, budget)
	}
	add := size.add
	if budget != nil {
		// Charge the arena's final slab, fragmentation, and capacity of the
		// key/value slice before allocating a speculative copy of this history.
		if err := budget.charge(64 << 10); err != nil {
			return TransferMetric{}, err
		}
		add = func(k, v []byte) error {
			if err := budget.charge(int64(2*(len(k)+len(v)) + 128)); err != nil {
				return err
			}
			return size.add(k, v)
		}
	}
	if err := r.store.visitTransferKeys(ctx, r.walk.reader, m, add, &r.measure); err != nil {
		return TransferMetric{}, err
	}
	if size.exceedsLimit() {
		size.Reason = "name limit"
		return TransferMetric{Config: m.MetricConfig, Version: transferVersion(m), Continuation: m.Continuation, NativeSkip: &size}, nil
	}
	r.walk.arena.free = r.walk.arena.slab
	return r.store.transferFromLimit(ctx, r.walk.reader, m, nativeMetricBytes, &r.walk)
}

type nativeExportResult struct {
	record TransferMetric
	err    error
}

type nativeExportSlot struct {
	ready    chan nativeExportResult
	consumed chan struct{}
}

func (s *NativeSource) writeParallelExport(ctx context.Context, out io.Writer, metas []Metadata, window *NativeWindow, workers int, reorderBytes int64, serial *nativeExportReader) error {
	workerCtx, cancel := context.WithCancel(ctx)
	stop := make(chan struct{})
	var running sync.WaitGroup
	defer func() {
		cancel()
		close(stop)
		running.Wait()
	}()

	// Each lane owns its iterator and one byte reservation. It cannot start
	// another name or reuse its arena until the writer has consumed its record.
	// This bounds lookahead by workers ordinals and keeps the oldest ordinal
	// independent of how much budget later ordinals have used.
	slots := make([]nativeExportSlot, workers)
	for lane := range slots {
		slot := nativeExportSlot{ready: make(chan nativeExportResult), consumed: make(chan struct{})}
		slots[lane] = slot
		running.Go(func() {
			reader := s.exportReader()
			defer reader.close()
			for i := lane; i < len(metas); i += workers {
				budget := nativeExportBudget{remaining: reorderBytes / int64(workers)}
				record, err := reader.prepare(workerCtx, metas[i], window, &budget)
				if budget.remaining < 0 {
					// A codec can translate a read or write error along the way.
					// Retry whenever it crossed the budget, regardless of its error.
					record, err = TransferMetric{}, errNativeExportBudget
				}
				select {
				case slot.ready <- nativeExportResult{record, err}:
				case <-stop:
					return
				}
				select {
				case <-slot.consumed:
				case <-stop:
					return
				}
			}
		})
	}
	return writeTransferStreamWindow(out, len(metas), window, func(i int) (TransferMetric, error) {
		if i > 0 {
			slots[(i-1)%workers].consumed <- struct{}{}
		}
		result := <-slots[i%workers].ready
		if result.err == errNativeExportBudget || ctx.Err() != nil {
			// Keep cancellation and omission checks at the same ordinal as the
			// serial writer, even if a worker finished before cancellation.
			return serial.prepare(ctx, metas[i], window, nil)
		}
		return result.record, result.err
	})
}
