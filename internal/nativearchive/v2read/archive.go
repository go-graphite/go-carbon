package v2read

import (
	"context"
	"fmt"
	"math"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
)

// RetentionArchive reads all slots in one archive's retention window. A
// zero Time marks absence. Present cells retain their original float bits.
func (r *Reader) RetentionArchive(ctx context.Context, name string, index int, now int64) (start, step int64, cells []v2core.ArchiveCell, err error) {
	if err := r.begin(ctx); err != nil {
		return 0, 0, nil, err
	}
	defer r.mu.RUnlock()
	metric, err := r.resolve(name)
	if err != nil {
		return 0, 0, nil, err
	}
	if index < 0 || index >= len(metric.Policy.Archives) || now < 0 || now > math.MaxUint32 {
		return 0, 0, nil, ErrRange
	}
	archive := metric.Policy.Archives[index]
	if archive.Count > MaxRenderPoints {
		return 0, 0, nil, fmt.Errorf("%q archive %d: %w", name, index, ErrTooLarge)
	}
	snap := r.snapshot
	if r.live != nil {
		pin, err := r.live()
		if err != nil {
			return 0, 0, nil, err
		}
		defer pin.Close()
		snap = pin
	}
	step = archive.Step
	start = alignNext(now-step*archive.Count, step)
	cells, _, err = r.archiveWinners(ctx, snap, name, metric, index, start, archive.Count, now)
	if err != nil {
		return 0, 0, nil, err
	}
	for i, cell := range cells {
		if cell.Time != start+int64(i)*step {
			cells[i] = v2core.ArchiveCell{}
		}
	}
	return start, step, cells, nil
}
