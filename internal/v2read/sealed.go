package v2read

import (
	"context"
	"errors"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
)

type sealedSource struct{ metric *metricState }

func (s *sealedSource) archive(step int64) int {
	for i, a := range s.metric.policy.Config.Archives {
		if a.Step == step {
			return i
		}
	}
	return -1
}
func (s *sealedSource) HasArchive(ctx context.Context, id uint64, step int64) (bool, error) {
	archive := s.archive(step)
	if archive < 0 || id != s.metric.meta.ID {
		return false, nil
	}
	return s.metric.hasSealedArchive(ctx, archive)
}

func (m *metricState) hasSealedArchive(ctx context.Context, archive int) (bool, error) {
	found := errors.New("archive found")
	err := m.sealed.ScanArchive(ctx, m.name, archive, 0, m.policy.Config.Archives[archive].Count, func(sealrollup.Record) error { return found })
	if errors.Is(err, found) {
		return true, nil
	}
	return false, err
}
func (s *sealedSource) Scan(ctx context.Context, id uint64, a Archive, from, until int64, yield func(Sample) error) error {
	return s.scan(ctx, id, a, from, until, yield, nil)
}

func (s *sealedSource) scan(ctx context.Context, id uint64, a Archive, from, until int64, yield func(Sample) error, write func(slot, stamp int64, bits uint64) bool) error {
	archive := s.archive(a.Step)
	if archive < 0 || id != s.metric.meta.ID {
		return nil
	}
	ranges, n := SlotRanges(a, from, until)
	if write != nil && n != 0 && archive == 0 {
		return s.metric.sealed.ScanRawArchiveRender(ctx, s.metric.name, ranges[0].From, ranges[n-1].Until, n == 2, yield, write)
	}
	if n == 2 && archive == 0 {
		return s.metric.sealed.ScanWrappedRawArchiveSamples(ctx, s.metric.name, ranges[0].From, ranges[1].Until, yield)
	}
	for _, r := range ranges[:n] {
		err := s.metric.sealed.ScanArchiveSamples(ctx, s.metric.name, archive, r.From, r.Until, yield)
		if err != nil {
			return err
		}
	}
	return nil
}
