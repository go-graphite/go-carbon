package v2daemon

import (
	"context"
	"time"

	"github.com/go-graphite/go-carbon/internal/v2core"
)

// The first receipt with both the SST and its descriptor verifies the immutable
// file. A later upload can record its receipt while this scan runs.
func (a *MoveAdmin) verifyCoveragePart(ctx context.Context, m *moveRecord, i int, part v2core.MovePart) error {
	nanos, scanErr := a.scanCoveragePart(ctx, part)
	// Receipt state may have advanced during the scan. Use the current record
	// for either the verified transition or the caller's failure receipt.
	current, err := a.load(m.ID)
	if err != nil {
		return err
	}
	*m = *current
	if m.Done || moveRank(m.Parts[i].State) >= 2 {
		return nil
	}
	m.ValidationNanos += nanos
	if scanErr != nil {
		return scanErr
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	return a.verified(m, i)
}

// Only the immutable read runs outside the receipt lock. The scan budget
// applies across moves and also bounds requests from other clients.
func (a *MoveAdmin) scanCoveragePart(ctx context.Context, part v2core.MovePart) (int64, error) {
	a.mu.Unlock()
	defer a.mu.Lock()
	return a.scanCoverageFile(ctx, part)
}

func (a *MoveAdmin) scanCoverageFile(ctx context.Context, part v2core.MovePart) (int64, error) {
	select {
	case a.coverageScans <- struct{}{}:
		defer func() { <-a.coverageScans }()
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	started := time.Now()
	err := v2core.VerifyCoverageMovePart(ctx, part)
	return time.Since(started).Nanoseconds(), err
}
