package prompart

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync/atomic"

	"github.com/prometheus/prometheus/model/labels"
	"golang.org/x/sync/errgroup"
)

const maxPartOpenWorkers = 4

func openLocalParts(ctx context.Context, count int, open func(context.Context, int) error) error {
	return openParts(ctx, count, min(maxPartOpenWorkers, runtime.GOMAXPROCS(0)), open)
}

// Workers claim one item at a time and join before the caller can publish or
// release the results.
func openParts(ctx context.Context, count, workers int, open func(context.Context, int) error) error {
	group, workCtx := errgroup.WithContext(ctx)
	var next atomic.Int64
	for range min(count, workers) {
		group.Go(func() error {
			for workCtx.Err() == nil {
				i := next.Add(1) - 1
				if i >= int64(count) {
					break
				}
				if err := open(workCtx, int(i)); err != nil {
					return err
				}
			}
			return workCtx.Err()
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

func openSealedBlock(ctx context.Context, root *os.Root, m importedInventory, indexed bool, cache localIndexCache) (sealedBlock, error) {
	return openInventoryParts(ctx, m, func(ctx context.Context, entry inventoryPart) (sealedPart, error) {
		return openSealedPart(ctx, root, m, entry, indexed, cache)
	})
}

func openInventoryParts(ctx context.Context, m importedInventory, open func(context.Context, inventoryPart) (sealedPart, error)) (_ sealedBlock, err error) {
	b := sealedBlock{manifest: m, parts: make([]sealedPart, len(m.Parts))}
	defer func() {
		if err != nil {
			err = errors.Join(err, b.close())
		}
	}()
	err = openLocalParts(ctx, len(m.Parts), func(ctx context.Context, i int) error {
		entry := m.Parts[i]
		part, err := open(ctx, entry)
		if err != nil {
			return fmt.Errorf("open part %s: %w", entry.name(), err)
		}
		b.parts[i] = part
		return nil
	})
	if err != nil {
		return sealedBlock{}, err
	}
	var order sourceRowOrder
	builder := labels.NewScratchBuilder(16)
	for _, part := range b.parts {
		if part.desc.SourceRows == 0 {
			continue
		}
		var first, last labels.Labels
		if part.sparse != nil {
			first, last = part.sparse.first, part.sparse.last
		} else {
			first = part.labelsAt(0, &builder)
			last = part.labelsAt(part.rowCount()-1, &builder)
		}
		if order.seen && labels.Compare(order.previous, first) >= 0 {
			return sealedBlock{}, errors.New("unordered source row keys across parts")
		}
		order.previous, order.seen = last, true
	}
	return b, nil
}
