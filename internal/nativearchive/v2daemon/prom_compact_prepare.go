package v2daemon

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

var errCompactPreparationJoin = fmt.Errorf("%w: compact preparation does not join the owner chain", errPromCheckpoint)

// The catalog preparer owns a private admission state. known holds the
// authenticated but unapplied links, including commits handed off by the
// writer. pending indexes the current backward walk in newest-first order.
type promCompactPreparation struct {
	base        prompart.IntakeCheckpointBase
	applied     promCheckpointCursor
	manifest    v2part.Digest
	boundary    promCheckpointBoundary
	state       *PrometheusStore
	snapshot    *promFullCheckpoint  // Apply only after the saved cursor joins the chain.
	previous    *promCheckpointImage // The owner-pinned base required by managed retirement.
	known       map[uint64]promCheckpointStep
	tip, cursor promCheckpointCursor
	pending     []uint64
	groups      []prompart.IntakeRetiredGroup
	proofs      []prompart.IntakeRetiredLink
	dirty       bool // An unpublished batch advanced the durable cache.
}

func newCompactPreparation(base prompart.IntakeCheckpointBase) *promCompactPreparation {
	at := checkpointBaseCursor(base)
	return &promCompactPreparation{base: base, applied: at, tip: at, cursor: at, known: make(map[uint64]promCheckpointStep)}
}

func (w *promCompactPreparation) close() {
	if w != nil {
		w.previous.close()
		if w.snapshot != nil {
			w.snapshot.image.close()
		}
	}
}

// Called with checkpointMu held, after the owner CAS and before cache trim.
// The writer can extend an idle preparer using the bytes it just committed.
// If the preparer is busy, hand off only the verified link and its addresses.
func (p *PrometheusStore) noteCompactCheckpoint(ctx context.Context, before prompart.IntakeCheckpointFrontier,
	link promCheckpointLink, increment prompart.IntakeCheckpointIncrement, raw []byte, storedBytes int,
) {
	catalog := p.archive.compact
	if catalog == nil || catalog.managed && p.reclaim == nil {
		return
	}
	step := checkpointStep(link, before.Increment, increment, raw, storedBytes, catalog.managed)
	if catalog.prepareMu.TryLock() {
		defer catalog.prepareMu.Unlock()
		w := catalog.preparation
		if w == nil && before.Checkpoint == 0 {
			w = newCompactPreparation(before.Base)
			w.state = p.newFullCheckpointState()
			catalog.preparation = w
		}
		if w != nil && w.state != nil && w.base == before.Base && w.applied == step.Before && ctx.Err() == nil {
			err := w.apply(ctx, step, raw, catalog.managed)
			if err == nil {
				w.tip, w.cursor = w.applied, w.applied
				return
			}
			// Applying a malformed link can mutate the scratch state.
			w.close()
			catalog.preparation = nil
			zapwriter.Logger("prometheus").Warn("extend Prometheus compact checkpoint", zap.Error(err))
		}
	}
	catalog.committed = append(catalog.committed, step)
}

func (w *promCompactPreparation) remember(steps []promCheckpointStep) {
	for _, step := range steps {
		if step.After.Through > w.applied.Through {
			w.known[step.After.Through] = step
		}
	}
}

func (p *PrometheusStore) advanceCompactPreparation(ctx context.Context, frontier prompart.IntakeCheckpointFrontier,
	steps []promCheckpointStep, take func() error,
) error {
	catalog := p.archive.compact
	w := catalog.preparation
	if w == nil || w.base != frontier.Base {
		w.close()
		w = p.loadCompactPreparation(ctx, frontier.Base)
		catalog.preparation = w
	}
	w.remember(steps)
	err := p.advanceCompactLinks(ctx, w, checkpointCursor(frontier), take)
	if errors.Is(err, errCompactPreparationJoin) && w.applied != checkpointBaseCursor(frontier.Base) {
		// The saved applied state is on a different chain. Restart from the
		// owner-pinned base; no state or proof from the fork can be published.
		p.removeCompactPreparation()
		w.close()
		w = newCompactPreparation(frontier.Base)
		catalog.preparation = w
		w.remember(steps)
		err = p.advanceCompactLinks(ctx, w, checkpointCursor(frontier), take)
	}
	return err
}

func (p *PrometheusStore) advanceCompactLinks(ctx context.Context, w *promCompactPreparation,
	target promCheckpointCursor, take func() error,
) error {
	var codec prompart.IntakeCheckpointCodec
	defer codec.Close()
	managed := p.archive.compact.managed
	if w.tip != target {
		w.tip, w.cursor = target, target
		w.pending = w.pending[:0]
	}
	for w.cursor != w.applied {
		if w.cursor.Through <= w.applied.Through {
			return errCompactPreparationJoin
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		step := w.known[w.cursor.Through]
		if !step.joins(w.cursor, w.base.Through) {
			if err := takeCompactLink(ctx, take); err != nil {
				return err
			}
			var err error
			step, _, err = p.readCheckpointStep(ctx, w.cursor, w.base.Through, &codec, true, managed)
			if err != nil {
				return err
			}
			w.known[step.After.Through] = step
			w.dirty = true
		}
		w.pending = append(w.pending, step.After.Through)
		w.cursor = step.Before
	}

	if w.state == nil {
		if err := p.restoreCompactPreparation(ctx, w); err != nil {
			return err
		}
	}
	for len(w.pending) != 0 {
		if err := takeCompactLink(ctx, take); err != nil {
			return err
		}
		i := len(w.pending) - 1
		step := w.known[w.pending[i]]
		raw := p.readLocalCheckpointStep(step.After)
		if raw == nil {
			fetched, body, err := p.readCheckpointStep(ctx, step.After, w.base.Through, &codec, false, managed)
			if err != nil {
				return err
			}
			if step.Proof.BodyBytes == 0 {
				// Pre-upgrade preparation receipts lack the stored length.
				step.Proof.BodyBytes = fetched.Proof.BodyBytes
			}
			if fetched != step {
				return errPromCheckpoint
			}
			raw = body
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := w.apply(ctx, step, raw, managed); err != nil {
			// Do not retain a state that may have partially applied a link.
			w.close()
			p.archive.compact.preparation = nil
			return err
		}
		w.cursor = w.applied
		w.pending = w.pending[:i]
		w.dirty = true
	}
	if w.applied != target || w.state.checkpointChain != target.Digest {
		return errCompactPreparationJoin
	}
	return nil
}

func takeCompactLink(ctx context.Context, take func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if take != nil {
		return take()
	}
	return nil
}

func (s promCheckpointStep) joins(at promCheckpointCursor, floor uint64) bool {
	return s.After == at && s.Before.Through < at.Through && s.Before.Through >= floor
}

func (p *PrometheusStore) restoreCompactPreparation(ctx context.Context, w *promCompactPreparation) error {
	state := p.newFullCheckpointState()
	switch {
	case w.snapshot != nil:
		if err := state.applyFullCheckpoint(ctx, *w.snapshot); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return errCompactPreparationJoin
		}
		w.snapshot.image.close()
		w.snapshot = nil
	case w.base.Through != 0:
		full, err := p.readWriterFullCheckpoint(ctx, w.base)
		if err != nil {
			return err
		}
		if err := state.applyFullCheckpoint(ctx, full); err != nil {
			full.image.close()
			return err
		}
		if p.archive.compact.managed {
			w.previous = full.image
		} else {
			full.image.close()
		}
	}
	w.state = state
	return nil
}

func (w *promCompactPreparation) apply(ctx context.Context, step promCheckpointStep, raw []byte, managed bool) error {
	if w.applied != step.Before {
		return errCompactPreparationJoin
	}
	last := step.After.Through
	w.state.retired = promJournalRetirement{through: last, digest: step.After.Digest}
	// The authenticated link is the smallest indivisible unit of replay.
	// Observe cancellation between links so a deadline cannot leave a
	// partly updated token table, auxiliary ring or latest-point map.
	_, err := w.state.applyCheckpointManifest(context.WithoutCancel(ctx), step.Manifest, step.Before.Through+1,
		last, nil, nil, raw, false, func(group promCheckpointBoundary) {
			w.boundary = group
			if managed {
				w.groups = append(w.groups, prompart.IntakeRetiredGroup{
					First: group.first, Last: group.first + group.size - 1, Bytes: group.bytes, BodyDigest: group.pin,
				})
			}
		})
	if err != nil {
		return err
	}
	if managed {
		w.proofs = append(w.proofs, step.Proof)
	}
	delete(w.known, last)
	w.applied, w.manifest = step.After, step.Manifest
	return nil
}

func (w *promCompactPreparation) committed(base prompart.IntakeCheckpointBase, image *promCheckpointImage) {
	if w.applied.Through == base.Through {
		at := checkpointBaseCursor(base)
		w.applied, w.tip, w.cursor = at, at, at
		w.groups, w.proofs, w.pending = nil, nil, nil
		clear(w.known)
	}
	w.previous.close()
	w.base, w.previous, w.dirty = base, image, false
}
