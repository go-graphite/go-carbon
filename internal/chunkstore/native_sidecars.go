package chunkstore

import (
	"errors"
	"fmt"

	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

func (s *Store) nativeSidecarSummary(record TransferMetric) (SidecarSummary, error) {
	return s.nativeSidecarSummaryIO(record.Config.Name, transferRecordIO(record))
}

func (s *Store) nativeSidecarSummaryIO(name string, kv ContinuationIO) (summary SidecarSummary, err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("native sidecar summary metric %q key %q: %w", name, SidecarSummaryKey, err)
			// The import caller also increments the native errors counter.
			zapwriter.Logger("storage").Error("native sidecar summary failed", zap.String("metric", name), zap.String("key", string(SidecarSummaryKey)), zap.Error(err))
		}
	}()
	value, err := kv.Get(SidecarSummaryKey)
	if err == nil {
		return DecodeSidecarSummary(value)
	}
	if !errors.Is(err, ErrNotFound) {
		return summary, err
	}
	if reader, ok := s.continuation.(ContinuationSidecarReader); ok {
		return reader.ReadSidecar(kv)
	}
	if inspector, ok := s.continuation.(ContinuationSidecars); ok {
		return inspector.InspectSidecar(kv)
	}
	return summary, nil
}
