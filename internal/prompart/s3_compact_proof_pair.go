package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// A packed entry pins two adjacent progress records. Only unpacked plans can
// authorize payload deletion. The registry wire format is unchanged.
type compactProofPair struct {
	Version  int
	Scope    v2part.Digest
	Children [2]compactProofProgress
}

func decodeCompactPair(raw []byte, binding v2part.Digest) (*compactProofPair, error) {
	if !bytes.HasPrefix(raw, []byte(`{"Version":2,`)) {
		return nil, nil
	}
	var pair compactProofPair
	if err := catalogJSON(raw, &pair); err != nil {
		return nil, err
	}
	left, right := pair.Children[0], pair.Children[1]
	if pair.Scope != binding || !left.valid() || !right.valid() || left.Cohort == right.Cohort ||
		left.Predecessor.Through > right.Predecessor.Through {
		return nil, ErrS3Corrupt
	}
	return &pair, nil
}

func (r *IntakeReclaimer) packCompactPair(ctx context.Context, proof *compactProofRegistry, exclude int, now time.Time) error {
	// Leave the head of each retirement phase free to finish its grace.
	phaseOne := slices.IndexFunc(proof.Committed, func(entry compactProofProgress) bool { return !entry.ProofDone && !entry.Done })
	index := -1
	var width uint64
	for i := len(proof.Committed) - 2; i > 0; i-- {
		if i == exclude || i+1 == exclude || i == phaseOne || i+1 == phaseOne {
			continue
		}
		end := proof.Base.Through
		if i+2 < len(proof.Committed) {
			end = proof.Committed[i+2].Predecessor.Through
		}
		start := proof.Committed[i].Predecessor.Through
		if span := max(end, start) - start; index < 0 || span < width {
			index, width = i, span
		}
	}
	left, right := proof.Committed[index], proof.Committed[index+1]
	pair := compactProofPair{Version: 2, Scope: r.binding, Children: [2]compactProofProgress{left, right}}
	raw, err := json.Marshal(pair)
	if err != nil {
		return err
	}
	id := fmt.Sprintf("%x", sha256.Sum256(raw))
	key := r.compact.cohortBase + id
	if err := r.stock.reserve(key, uint64(len(raw)), stockReclamation); err != nil {
		return err
	}
	if err := r.readbackCompactMetadata(ctx, key, raw, compactCohortBytes); err != nil {
		return err
	}
	packed := compactProofProgress{
		Cohort: id, Predecessor: left.Predecessor,
		Committed: maxS3Time(now, maxS3Time(left.Committed, right.Committed)),
		// Readers of the original registry deny ambiguous predecessor holds.
		Closed: true, ProofDone: left.ProofDone && right.ProofDone,
	}
	proof.Committed = slices.Replace(slices.Clone(proof.Committed), index, index+2, packed)
	return nil
}

func (r *IntakeReclaimer) unpackCompactPair(ctx context.Context, base IntakeCheckpointBase, packed compactProofProgress,
	pair compactProofPair, etag string,
) error {
	return r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
		return r.fenced(call, base, func(call context.Context) error {
			fence := roots.compact.fence
			state := fence.state
			proof := *state.Compact
			index := slices.Index(proof.Committed, packed)
			if index < 0 || pair.Children[0].Predecessor != packed.Predecessor ||
				pair.Children[1].Predecessor.Through > base.Through {
				return ErrS3CatalogCoverage
			}
			if len(proof.Committed)+btoi(proof.Pending != "") == compactProofLimit {
				if err := r.packCompactPair(call, &proof, index, roots.compact.receipt.now); err != nil {
					return err
				}
				index = slices.Index(proof.Committed, packed)
			}
			for i := range pair.Children {
				pair.Children[i].Committed = maxS3Time(pair.Children[i].Committed, packed.Committed)
			}
			proof.Committed = slices.Replace(slices.Clone(proof.Committed), index, index+1, pair.Children[:]...)
			state.Compact = &proof
			if err := fence.update(call, state); err != nil {
				return err
			}
			key := r.compact.cohortBase + packed.Cohort
			if _, held := roots.Held[key]; held {
				return nil
			}
			return r.deleteMetadata(call, key, etag)
		})
	})
}

// At a repeated checkpoint ordinal, an earlier closure must leave the exact
// unclosed predecessor (including its shards) available for rollback holds.
func (s compactProofRegistry) openCompactPredecessor(ctx context.Context, source *s3ReadSource,
	entries []compactProofProgress, ordinal uint64, inside func(string) bool,
) (bool, error) {
	for i, entry := range entries {
		if entry.Done || entry.Predecessor.Through > ordinal ||
			i+1 < len(entries) && entries[i+1].Predecessor.Through < ordinal {
			continue
		}
		if !entry.Closed {
			if entry.Predecessor.Through == ordinal && inside(intakeBaseKey(s.Checkpoint, s.Owner, entry.Predecessor)) {
				return true, nil
			}
			continue
		}
		if entry.Next != 0 {
			continue
		}
		pin, _ := catalogDigest(entry.Cohort)
		key := fmt.Sprintf("prom-journal-v1/%s/retention-v1/%x/cohort/%s", s.Journal, s.Owner, entry.Cohort)
		raw, err := source.readPinned(ctx, s.Binding, key, pin, compactCohortBytes)
		if err != nil {
			return false, err
		}
		pair, err := decodeCompactPair(raw, s.Binding)
		if err != nil {
			return false, err
		}
		if pair != nil {
			open, err := s.openCompactPredecessor(ctx, source, pair.Children[:], ordinal, inside)
			if open || err != nil {
				return open, err
			}
		}
	}
	return false, nil
}
