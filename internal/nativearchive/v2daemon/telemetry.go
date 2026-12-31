package v2daemon

import "github.com/go-graphite/go-carbon/internal/nativearchive/v2core"

// Observation can be collected while the store is receiving, serving or
// shutting down. Collection never takes the admission or owner lock.
func (s *Store) Observation() *v2core.WriterObservation { return s.writer.Observation() }

// Observation is the native owner's telemetry for this shadow session.
func (m *Mirror) Observation() *v2core.WriterObservation { return m.store.Observation() }
