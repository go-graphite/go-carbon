package amruntime

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/alertmanager/marker"
	"github.com/prometheus/alertmanager/silence"
	"github.com/prometheus/alertmanager/types"
	"github.com/prometheus/common/model"
)

// Mimir's v2 API reports the last dispatch result for each alert. Keep that
// view alongside the per-group markers used by the stock dispatcher.
type tenantAlertStatus struct {
	*silence.Silencer
	mu     sync.RWMutex
	alerts map[model.Fingerprint]dispatchedAlertStatus
}

type dispatchedAlertStatus struct {
	updatedAt time.Time
	processed bool
	inhibited []string
	silenced  []string
}

func (s *tenantAlertStatus) PostStore(a *types.Alert, existing bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fp := a.Fingerprint()
	var status dispatchedAlertStatus
	if existing {
		status = s.alerts[fp]
	}
	status.updatedAt = a.UpdatedAt
	s.alerts[fp] = status
}

func (s *tenantAlertStatus) PostDelete(a *types.Alert) {
	s.mu.Lock()
	defer s.mu.Unlock()
	fp := a.Fingerprint()
	if status, ok := s.alerts[fp]; ok && status.updatedAt.Equal(a.UpdatedAt) {
		delete(s.alerts, fp)
	}
}

func (s *tenantAlertStatus) forAPI(ctx context.Context, labels model.LabelSet) {
	m, ok := marker.FromContext(ctx)
	if !ok {
		return
	}
	fp := labels.Fingerprint()
	s.mu.RLock()
	status := s.alerts[fp]
	s.mu.RUnlock()
	if status.processed {
		m.SetInhibited(fp, status.inhibited)
		m.SetSilenced(fp, status.silenced)
	}
}

type dispatchAlertMarker struct {
	marker.AlertMarker
	status *tenantAlertStatus
}

func (m dispatchAlertMarker) SetInhibited(fp model.Fingerprint, by []string) {
	m.AlertMarker.SetInhibited(fp, by)
	m.status.mu.Lock()
	defer m.status.mu.Unlock()
	if status, ok := m.status.alerts[fp]; ok {
		status.processed = true
		status.inhibited = slices.Clone(by)
		m.status.alerts[fp] = status
	}
}

func (m dispatchAlertMarker) SetSilenced(fp model.Fingerprint, by []string) {
	m.AlertMarker.SetSilenced(fp, by)
	m.status.mu.Lock()
	defer m.status.mu.Unlock()
	if status, ok := m.status.alerts[fp]; ok {
		status.processed = true
		status.silenced = slices.Clone(by)
		m.status.alerts[fp] = status
	}
}
