package amruntime

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
)

func (r *Runtime) readOwnedConfig(ctx context.Context, id string) (alertstore.Config, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, r.opts.Ownership.BucketTimeout)
	defer cancel()
	obj, err := r.opts.Store.GetConfig(ctx, id)
	switch {
	case errors.Is(err, alertstore.ErrNotFound):
		return alertstore.Config{Tenant: id, RawConfig: fallbackConfig}, false, nil
	case err != nil:
		return alertstore.Config{}, false, err
	case obj.RawConfig == "":
		obj.RawConfig = fallbackConfig
	}
	return obj, true, nil
}

func (r *Runtime) readOwnedCheckpoint(ctx context.Context, id string) (alertstore.Checkpoint, string, error) {
	ctx, cancel := context.WithTimeout(ctx, r.opts.Ownership.BucketTimeout)
	defer cancel()
	checkpoint, tag, err := r.opts.Store.GetCheckpointVersion(ctx, id)
	if errors.Is(err, alertstore.ErrNotFound) {
		err = nil
	}
	return checkpoint, tag, err
}

// syncOwnedTenant holds the tenant slot lock throughout a role transition.
// Without peers the promoted runtime is rebuilt from the checkpoint. A
// replicated standby retains its live state and merges the fenced checkpoint.
func (r *Runtime) syncOwnedTenant(ctx context.Context, id string, slot *tenantSlot, initialize bool) error {
	var roleErr error
	if slot.grant.tag != "" {
		if err := r.renew(ctx, id, slot); err != nil {
			roleErr = r.loseOwnership(ctx, id, slot, err)
		}
	}
	obj, found, err := r.readOwnedConfig(ctx, id)
	if err != nil {
		return errors.Join(roleErr, err)
	}
	if slot.grant.tag != "" {
		if found {
			return r.apply(slot.current, id, obj)
		}
		// The config was removed. Use a CAS empty checkpoint so an older
		// writer cannot recreate the retired tenant state.
		err := r.retireOwnedTenant(ctx, id, slot)
		if !initialize || err != nil {
			return err
		}
	}
	if !found && !initialize {
		slot.clearStandby()
		return roleErr
	}
	if roleErr == nil && !r.now().Before(slot.retryAfter) {
		next, err := r.claim(ctx, id)
		if err == nil && next.tag != "" {
			err = r.promote(ctx, id, slot, initialize, next)
			if err == nil {
				return nil
			}
			roleErr = errors.Join(roleErr, err, r.release(ctx, id, next))
			slot.retryAfter = r.now().Add(r.opts.PollInterval)
		} else if err != nil && !errors.Is(err, alertstore.ErrPreconditionFailed) {
			roleErr = errors.Join(roleErr, err)
		}
	}
	return errors.Join(roleErr, r.loadStandby(ctx, id, slot, obj))
}

func (r *Runtime) promote(ctx context.Context, id string, slot *tenantSlot, initialize bool, next grant) error {
	ctx, cancel := r.grantContext(ctx, next)
	defer cancel()
	obj, found, err := r.readOwnedConfig(ctx, id)
	if err != nil {
		return err
	}
	if !found && !initialize {
		return alertstore.ErrNotFound
	}
	checkpoint, tag, err := r.readOwnedCheckpoint(ctx, id)
	if err != nil {
		return err
	}
	// Check the sidecar *after* reading fullstate. A stalled claimant must
	// never acquire the new owner's checkpoint ETag and write over it.
	current, err := r.readGrant(ctx, id)
	if err != nil {
		return err
	}
	if current.tag != next.tag || remainingOwnership(r.now(), next.record.Expires) <= 0 {
		return errOwnershipLost
	}
	fenceCtx, cancelFence := context.WithTimeout(ctx, r.opts.Ownership.BucketTimeout)
	newTag, err := r.opts.Store.PutCheckpointIfMatch(fenceCtx, id, checkpoint, tag)
	cancelFence()
	if err != nil {
		return err
	}
	if !found {
		marker := alertstore.Config{Tenant: id}
		markerCtx, cancelMarker := context.WithTimeout(ctx, r.opts.Ownership.BucketTimeout)
		_, err := r.bucket.PutIfMatch(markerCtx, "alerts/"+id, marker.Encode(), "")
		cancelMarker()
		if err != nil {
			return err
		}
	}
	if ctx.Err() != nil || remainingOwnership(r.now(), next.record.Expires) <= 0 {
		return errOwnershipLost
	}
	authority := newDeliveryAuthority(r.now, next.record.Expires)
	if r.replication != nil {
		return r.promoteWithPeers(ctx, id, slot, obj, checkpoint, authority, next, newTag)
	}
	t, err := r.startTenant(ctx, id, obj, &checkpoint, authority)
	if err != nil {
		authority.revoke()
		return err
	}
	if ctx.Err() != nil || !authority.active() {
		authority.revoke()
		t.close()
		return errOwnershipLost
	}
	if slot.current != nil {
		slot.current.close()
	}
	slot.current, slot.grant, slot.checkpointTag = t, next, newTag
	return nil
}

func (r *Runtime) loadStandby(ctx context.Context, id string, slot *tenantSlot, obj alertstore.Config) error {
	checkpoint, tag, err := r.readOwnedCheckpoint(ctx, id)
	var invalid *alertstore.StateDecodeError
	if err != nil && (slot.current != nil || !errors.As(err, &invalid)) {
		return err
	}
	if slot.current != nil && (slot.checkpointTag == tag || r.replication != nil) {
		if slot.checkpointTag != tag {
			slot.current.state.MergeCheckpoint(checkpoint, slot.current.logger)
			slot.checkpointTag = tag
		}
		return r.apply(slot.current, id, obj)
	}
	t, startErr := r.startTenant(ctx, id, obj, &checkpoint, nil)
	if startErr != nil {
		return startErr
	}
	if slot.current != nil {
		slot.current.close()
	}
	slot.current, slot.checkpointTag = t, tag
	return err
}

func (r *Runtime) grantContext(ctx context.Context, g grant) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, remainingOwnership(r.now(), g.record.Expires))
}

// persistOwner runs under the slot lock. Every failed write leaves authority
// uncertain, including when a request timed out after the bucket committed it.
func (r *Runtime) persistOwner(ctx context.Context, id string, slot *tenantSlot) error {
	err := r.writeOwnerCheckpoint(ctx, slot)
	if err == nil {
		return nil
	}
	err = r.loseOwnership(ctx, id, slot, err)
	obj, found, readErr := r.readOwnedConfig(ctx, id)
	if readErr != nil || !found {
		return errors.Join(err, readErr)
	}
	return errors.Join(err, r.loadStandby(ctx, id, slot, obj))
}

func (r *Runtime) writeOwnerCheckpoint(ctx context.Context, slot *tenantSlot) error {
	ctx, cancel := context.WithTimeout(ctx, min(r.opts.Ownership.BucketTimeout, remainingOwnership(r.now(), slot.grant.record.Expires)))
	defer cancel()
	tag, err := slot.current.state.PersistIfMatch(ctx, r.opts.Store, slot.checkpointTag)
	if err == nil {
		slot.checkpointTag = tag
	}
	return err
}

func (r *Runtime) loseOwnership(ctx context.Context, id string, slot *tenantSlot, cause error) error {
	err := r.stopOwner(ctx, id, slot, false)
	slot.retryAfter = r.now().Add(r.opts.PollInterval)
	return errors.Join(cause, err)
}

func (r *Runtime) stopOwner(ctx context.Context, id string, slot *tenantSlot, flush bool) error {
	t, old := slot.current, slot.grant
	t.authority.revoke()
	t.close()
	var checkpointErr, drainErr error
	if flush && remainingOwnership(r.now(), old.record.Expires) > 0 {
		checkpointErr = r.writeOwnerCheckpoint(ctx, slot)
		if t.replica != nil && checkpointErr == nil {
			remaining := remainingOwnership(r.now(), old.record.Expires) - r.opts.Ownership.BucketTimeout
			if remaining > 0 {
				drainCtx, cancel := context.WithTimeout(ctx, remaining)
				drainErr = t.replica.drain(drainCtx)
				cancel()
			} else {
				drainErr = errOwnershipLost
			}
		}
	}
	if t.replica != nil {
		t.replica.stop()
	}
	slot.current, slot.grant = nil, grant{}
	return errors.Join(checkpointErr, drainErr, r.release(ctx, id, old))
}

func (r *Runtime) retireOwnedTenant(ctx context.Context, id string, slot *tenantSlot) error {
	ctxWrite, cancel := context.WithTimeout(ctx, min(r.opts.Ownership.BucketTimeout, remainingOwnership(r.now(), slot.grant.record.Expires)))
	defer cancel()
	slot.current.authority.revoke()
	slot.current.close()
	old := slot.grant
	if replica := slot.current.replica; replica != nil {
		replica.stop()
		old.record.Retired = old.record.Generation
		slot.retiredGeneration = old.record.Retired
	}
	_, err := r.opts.Store.PutCheckpointIfMatch(ctxWrite, id, alertstore.Checkpoint{}, slot.checkpointTag)
	slot.current, slot.grant = nil, grant{}
	return errors.Join(err, r.release(ctx, id, old))
}

func writeOwnershipUnavailable(w http.ResponseWriter) {
	http.Error(w, "Alertmanager not ready", http.StatusServiceUnavailable)
}

// Hold success until the corresponding mutation is durable and still served
// by the owner. Error responses retain the stock handler's headers and body.
type mutationResponse struct {
	headers http.Header
	code    int
	body    bytes.Buffer
}

func (m *mutationResponse) Header() http.Header { return m.headers }

func (m *mutationResponse) WriteHeader(code int) {
	if m.code == 0 {
		m.code = code
	}
}

func (m *mutationResponse) Write(data []byte) (int, error) {
	m.WriteHeader(http.StatusOK)
	return m.body.Write(data)
}

func (m *mutationResponse) success() bool { return m.code < http.StatusBadRequest }

func (m *mutationResponse) send(w http.ResponseWriter) {
	for name, values := range m.headers {
		w.Header()[name] = values
	}
	m.WriteHeader(http.StatusOK)
	w.WriteHeader(m.code)
	_, _ = io.Copy(w, &m.body)
}

func (r *Runtime) serveOwnedMutation(w http.ResponseWriter, req *http.Request, id string, slot *tenantSlot, handler http.Handler, checkpoint, retire bool) {
	if slot.current == nil || !slot.current.authority.active() {
		writeOwnershipUnavailable(w)
		return
	}
	ctx, cancel := r.grantContext(req.Context(), slot.grant)
	defer cancel()
	result := &mutationResponse{headers: make(http.Header)}
	handler.ServeHTTP(result, req.WithContext(ctx))
	if result.success() {
		commitCtx := context.WithoutCancel(req.Context())
		var err error
		switch {
		case !slot.current.authority.active():
			err = r.loseOwnership(commitCtx, id, slot, errOwnershipLost)
		case retire:
			err = r.retireOwnedTenant(commitCtx, id, slot)
		case checkpoint:
			err = r.persistOwner(commitCtx, id, slot)
		}
		if err != nil {
			r.report(id, "commit mutation", err)
			writeOwnershipUnavailable(w)
			return
		}
	}
	result.send(w)
}
