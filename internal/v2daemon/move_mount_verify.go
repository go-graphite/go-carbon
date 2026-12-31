package v2daemon

import (
	"cmp"
	"context"
	"fmt"
	"runtime"
	"slices"
	"time"

	"github.com/go-graphite/go-carbon/internal/v2core"
	"golang.org/x/sync/errgroup"
)

// Coverage mounts validate the staged files together on the final receipt.
// Each worker only reads its immutable SST. Receipt updates stay serialized
// and adoption remains gated on every file being verified.
func (a *MoveAdmin) verifyCoverageReceived(ctx context.Context, m *moveRecord) error {
	if slices.ContainsFunc(m.Parts, func(file MoveFileStatus) bool { return file.State == "pending" }) {
		return nil
	}
	received := make(map[string]int)
	for i, file := range m.Parts {
		if file.State == "received" {
			received[file.Name] = i
		}
	}
	type job struct {
		part  *v2core.MovePart
		index int
	}
	jobs := make([]job, 0, min(len(received), len(m.Request.Parts)))
	for i := range m.Request.Parts {
		part := &m.Request.Parts[i]
		if index, ok := received[fmt.Sprintf("%x", part.Descriptor.SHA256)]; ok {
			jobs = append(jobs, job{part: part, index: index})
		}
	}
	if len(jobs) == 0 {
		return nil
	}
	// Run large SSTs first so they can overlap the smaller seals.
	slices.SortFunc(jobs, func(a, b job) int {
		return cmp.Compare(b.part.Descriptor.Bytes, a.part.Descriptor.Bytes)
	})
	started := time.Now()
	group, scanCtx := errgroup.WithContext(ctx)
	group.SetLimit(min(8, runtime.GOMAXPROCS(0)))
	for _, j := range jobs {
		if scanCtx.Err() != nil {
			break
		}
		group.Go(func() error {
			return v2core.VerifyCoverageMovePart(scanCtx, *j.part)
		})
	}
	err := group.Wait()
	m.ValidationNanos += time.Since(started).Nanoseconds()
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	for _, j := range jobs {
		if err = a.verified(m, j.index); err != nil {
			return err
		}
	}
	return nil
}
