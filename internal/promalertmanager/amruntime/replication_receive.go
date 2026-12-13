package amruntime

import (
	"context"
	"errors"
	"net/http"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertsapi"
	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
)

type receivedPeerState struct {
	owner        string
	generation   uint64
	alertVersion uint64
}

func (s receivedPeerState) matches(update alertsapi.PeerUpdate) bool {
	return s.owner == update.Owner && s.generation == update.Generation
}

func (r *Runtime) receivePeerUpdate(ctx context.Context, update alertsapi.PeerUpdate) int {
	id := update.Tenant
	if !r.allowedTenant(id) {
		return http.StatusForbidden
	}
	slot := r.tenant(id)
	slot.mu.Lock()
	defer slot.mu.Unlock()
	if r.replication.closing.Load() {
		return http.StatusServiceUnavailable
	}
	if slot.grant.tag != "" {
		return http.StatusConflict
	}
	synced := slot.current != nil && slot.received.matches(update)
	if update.Kind == alertsapi.PeerProbe {
		if !synced {
			return http.StatusConflict
		}
		return http.StatusNoContent
	}
	// Match the authoritative record even if this standby has not yet polled
	// after a takeover. The slot lock serializes incoming writes and promotion.
	current, err := r.readGrant(ctx, id)
	if err != nil {
		r.report(id, "authorize peer update", err)
		return http.StatusServiceUnavailable
	}
	record := current.record
	if record.Owner != update.Owner || record.Generation != update.Generation ||
		!r.now().Before(record.Expires.Add(r.opts.Ownership.SkewMargin)) {
		return http.StatusConflict
	}
	if slot.observeRetirement(record.Retired) {
		synced = false
	}
	switch update.Kind {
	case alertsapi.PeerSnapshot:
		if !synced || update.AlertVersion > slot.received.alertVersion {
			return r.receivePeerSnapshot(ctx, id, slot, update)
		}
		// Native state may have changed without advancing the alert counter.
	case alertsapi.PeerAlerts:
		if !synced || update.AlertVersion > slot.received.alertVersion+1 {
			return http.StatusConflict
		}
		if update.AlertVersion <= slot.received.alertVersion {
			return http.StatusNoContent
		}
		if err := slot.current.alerts.Put(ctx, update.Alerts...); err != nil {
			r.report(id, "merge peer alerts", err)
			return http.StatusServiceUnavailable
		}
		slot.received.alertVersion = update.AlertVersion
		return http.StatusNoContent
	default:
		if !synced {
			return http.StatusConflict
		}
	}
	return mergePeerState(slot.current, update)
}

func (r *Runtime) receivePeerSnapshot(ctx context.Context, id string, slot *tenantSlot, update alertsapi.PeerUpdate) int {
	obj, exists, err := r.readOwnedConfig(ctx, id)
	if err != nil {
		r.report(id, "load config for peer snapshot", err)
		return http.StatusServiceUnavailable
	}
	if !exists {
		return http.StatusConflict
	}
	if err := r.loadStandby(ctx, id, slot, obj); err != nil {
		r.report(id, "initialize standby for peer snapshot", err)
		return http.StatusServiceUnavailable
	}
	if status := mergePeerState(slot.current, update); status != http.StatusNoContent {
		return status
	}
	if slot.received.generation != 0 {
		next, err := r.resetStandbyAlerts(slot.current, id, obj)
		if err != nil {
			r.report(id, "replace pending alerts from peer snapshot", err)
			return http.StatusServiceUnavailable
		}
		slot.current = next
	}
	if err := slot.current.alerts.Put(ctx, update.Alerts...); err != nil {
		r.report(id, "merge peer snapshot alerts", err)
		return http.StatusServiceUnavailable
	}
	slot.received = receivedPeerState{owner: update.Owner, generation: update.Generation, alertVersion: update.AlertVersion}
	return http.StatusNoContent
}

func mergePeerState(t *tenantRuntime, update alertsapi.PeerUpdate) int {
	if len(update.Silences) != 0 {
		if err := t.state.Silences.Merge(update.Silences); err != nil {
			return http.StatusBadRequest
		}
	}
	if len(update.NFLog) != 0 {
		if err := t.state.NotificationLog.Merge(update.NFLog); err != nil {
			return http.StatusBadRequest
		}
	}
	return http.StatusNoContent
}

func (s *tenantSlot) clearStandby() {
	if s.current != nil {
		s.current.close()
		s.current = nil
	}
	s.received = receivedPeerState{}
	s.checkpointTag = ""
}

func (s *tenantSlot) observeRetirement(generation uint64) bool {
	if generation <= s.retiredGeneration {
		return false
	}
	s.clearStandby()
	s.retiredGeneration = generation
	return true
}

func (r *Runtime) promoteWithPeers(ctx context.Context, id string, slot *tenantSlot, obj alertstore.Config,
	checkpoint alertstore.Checkpoint, authority *deliveryAuthority, next grant, checkpointTag string,
) error {
	slot.observeRetirement(next.record.Retired)
	t := slot.current
	if t == nil {
		var err error
		t, err = r.startTenant(ctx, id, obj, &checkpoint, nil)
		if err != nil {
			authority.revoke()
			return err
		}
	} else {
		t.state.MergeCheckpoint(checkpoint, t.logger)
	}
	source := r.replication.source(id, t, next.record)
	err := r.configure(t, id, obj, authority)
	if err != nil || ctx.Err() != nil || !authority.active() {
		authority.revoke()
		source.stop()
		if t == slot.current {
			slot.clearStandby()
		} else {
			t.close()
		}
		return errors.Join(errOwnershipLost, err)
	}
	t.replica = source
	slot.current, slot.grant, slot.checkpointTag = t, next, checkpointTag
	slot.received = receivedPeerState{}
	source.register()
	return nil
}
