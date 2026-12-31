package alertsapi

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/prometheus/alertmanager/cluster/clusterpb"
	"github.com/prometheus/alertmanager/nflog"
	"github.com/prometheus/alertmanager/silence"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
)

// RuntimeState holds the live Alertmanager state and its original envelope.
type RuntimeState struct {
	Silences        *silence.Silences
	NotificationLog *nflog.Log

	tenant     string
	checkpoint alertstore.Checkpoint
}

func LoadRuntimeState(ctx context.Context, store alertstore.Store, tenant string, retention time.Duration, logger *slog.Logger, reg prometheus.Registerer) (*RuntimeState, error) {
	checkpoint, err := store.GetCheckpoint(ctx, tenant)
	var corrupt *alertstore.StateDecodeError
	switch {
	case errors.Is(err, alertstore.ErrNotFound):
	case errors.As(err, &corrupt):
		logger.Warn("could not decode Alertmanager checkpoint, starting empty", "err", err)
	case err != nil:
		return nil, err
	}
	return RestoreRuntimeState(tenant, checkpoint, retention, logger, reg)
}

// RestoreRuntimeState loads the exact checkpoint version chosen by ownership.
func RestoreRuntimeState(tenant string, checkpoint alertstore.Checkpoint, retention time.Duration, logger *slog.Logger, reg prometheus.Registerer) (*RuntimeState, error) {
	silences, err := silence.New(silence.Options{Retention: retention, Logger: logger, Metrics: reg})
	if err != nil {
		return nil, err
	}
	notifications, err := nflog.New(nflog.Options{Retention: retention, Logger: logger, Metrics: reg})
	if err != nil {
		return nil, err
	}
	state := &RuntimeState{Silences: silences, NotificationLog: notifications, tenant: tenant}
	state.MergeCheckpoint(checkpoint, logger)
	return state, nil
}

// MergeCheckpoint retains newer in-memory entries and takes the checkpoint's
// envelope and unmanaged parts as the basis for the next checkpoint.
func (s *RuntimeState) MergeCheckpoint(checkpoint alertstore.Checkpoint, logger *slog.Logger) {
	for _, part := range checkpoint.State.GetParts() {
		var mergeErr error
		switch part.GetKey() {
		case "sil:" + s.tenant:
			mergeErr = s.Silences.Merge(part.GetData())
		case "nfl:" + s.tenant:
			mergeErr = s.NotificationLog.Merge(part.GetData())
		}
		if mergeErr != nil {
			logger.Warn("could not restore Alertmanager checkpoint part", "part", part.GetKey(), "err", mergeErr)
		}
	}
	if checkpoint.State == nil {
		checkpoint.State = new(clusterpb.FullState)
	}
	s.checkpoint = checkpoint
}

// Persist updates the two managed parts while retaining the other parts and
// wire extensions. Callers serialize persistence for this tenant.
func (s *RuntimeState) Persist(ctx context.Context, store alertstore.Store) error {
	if err := s.snapshot(); err != nil {
		return err
	}
	return store.PutCheckpoint(ctx, s.tenant, s.checkpoint)
}

// PersistIfMatch updates the checkpoint using the caller's last version.
func (s *RuntimeState) PersistIfMatch(ctx context.Context, store alertstore.Store, match string) (string, error) {
	if err := s.snapshot(); err != nil {
		return "", err
	}
	return store.PutCheckpointIfMatch(ctx, s.tenant, s.checkpoint, match)
}

func (s *RuntimeState) snapshot() error {
	silences, err := s.Silences.MarshalBinary()
	if err != nil {
		return fmt.Errorf("snapshot silences: %w", err)
	}
	notifications, err := s.NotificationLog.MarshalBinary()
	if err != nil {
		return fmt.Errorf("snapshot notifications: %w", err)
	}
	replacePart(s.checkpoint.State, "nfl:"+s.tenant, notifications)
	replacePart(s.checkpoint.State, "sil:"+s.tenant, silences)
	return nil
}

func replacePart(state *clusterpb.FullState, key string, data []byte) {
	// Keep extension fields on duplicate parts, but write the snapshot only
	// once so obsolete records cannot be merged back on restart.
	var found bool
	for _, part := range state.Parts {
		if part.GetKey() != key {
			continue
		}
		part.Data = nil
		if !found {
			part.Data = data
			found = true
		}
	}
	if !found {
		state.Parts = append(state.Parts, &clusterpb.Part{Key: key, Data: data})
	}
}
