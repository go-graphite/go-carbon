package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const (
	compactCohortBytes           = 32 << 10
	compactCheckpointObjectBytes = 257 << 20 // Includes the stored compression header.
)

type compactProofPhase uint8

const (
	compactJournalProofs compactProofPhase = iota + 1
	compactCheckpointProofs
	compactBaseProofs
	compactLooseSeals
)

type compactProofPlan struct {
	Phase       compactProofPhase
	Position    int
	Previous    string `json:",omitempty"`
	PointerETag string
	Revision    string
	Floor       string
	Destination string              `json:",omitempty"` // Empty only in a single-bucket fixture.
	Loose       *compactLooseSeal   `json:",omitempty"`
	Resume      *compactLooseResume `json:",omitempty"`
}

type compactLooseResume struct {
	Next, PageEnd int
}

type compactProofChild struct {
	Phase compactProofPhase
	Plan  string
}

type compactProofCohort struct {
	Version  int
	Scope    v2part.Digest
	Epoch    v2part.PartID
	Before   IntakeCheckpointFrontier
	After    IntakeCheckpointBase
	Seal     v2part.Digest
	Observed time.Time
	Children []compactProofChild
}

func (r *IntakeReclaimer) validCompactTransition(before IntakeCheckpointFrontier, after IntakeCheckpointBase) bool {
	if before.Owner != r.owner || before.Checkpoint > before.Journal ||
		!after.Valid() || !after.Compact || after.Catalog.Scope != catalogScope(r.compact.prefix, r.compact.publisher.prefix) ||
		!canAdvanceCheckpointBase(before.Base, after, before.RetainedBeforeMS) && !sameCompactRootBoundary(before.Base, after) {
		return false
	}
	if after.Through == before.Base.Through {
		return after.Link == before.Base.Link && (after.Catalog.Through > before.Base.Catalog.Through || sameCompactRootBoundary(before.Base, after))
	}
	return after.Through == before.Checkpoint && after.Link == before.Digest
}

func (p *compactProofRoots) verifyRootRebind(before IntakeCheckpointFrontier, after IntakeCheckpointBase) (replacement bool, err error) {
	if !sameCompactRootBoundary(before.Base, after) {
		return false, nil
	}
	proof := p.fence.state.Compact
	if batch := proof.Expiry; batch != nil {
		if mustCatalogPin(batch.Before) == before.Base.Catalog.Root && mustCatalogPin(batch.After) == after.Catalog.Root &&
			before.RetainedBeforeMS >= batch.CutoffMS {
			return false, nil
		}
	} else if p.catalog.root.replacesRoot(fmt.Sprintf("%x", before.Base.Catalog.Root)) {
		if p.destinationRoot == "" {
			return true, nil
		}
		if proof.Mirror == nil || !proof.Mirror.matches(p.destination, p.mirror) {
			return false, ErrS3CatalogCoverage
		}
		if !p.finalMirror {
			if p.destinationRoot != p.catalog.pointer.Root {
				return false, ErrS3CatalogCoverage
			}
			return true, nil
		}
		o := p.catalog.root.Owners[0]
		merged := o.Replacements[len(o.Replacements)-1].Merged
		mirrored, ok := p.destination.root.Owners[0].generation(merged.Last)
		if ok && sameCatalogGeneration(mirrored, merged) {
			return true, nil
		}
	}
	return false, ErrS3CatalogCoverage
}

func (r *IntakeReclaimer) validCompactPlan(p intakeDeletePlan) bool {
	if r.compact == nil || p.Compact == nil || p.Version != 3 || p.Scope != r.binding || p.Owner != r.owner ||
		p.Epoch == (v2part.PartID{}) || p.OwnerRecord == (v2part.Digest{}) || p.Roots == (v2part.Digest{}) ||
		p.Seal == (v2part.Digest{}) || p.Observed.IsZero() || p.Grace < intakeRetentionMinimumGrace ||
		p.Expiry != nil || len(p.Keys) == 0 ||
		p.Supersedes != "" && !validRetentionDigest(p.Supersedes) || !r.validCompactTransition(p.Before, p.After) {
		return false
	}
	proof := p.Compact
	if proof.Phase < compactJournalProofs || proof.Phase > compactLooseSeals ||
		proof.Position < 0 || proof.Position >= compactProofLimit || !validBlockUploadsPrefix(proof.Revision) ||
		proof.PointerETag == "" || !validRetentionDigest(proof.Floor) ||
		(proof.Position == 0) != (proof.Previous == "") || proof.Previous != "" && !validRetentionDigest(proof.Previous) ||
		(r.compact.destination == nil) != (proof.Destination == "") ||
		proof.Destination != "" && !validRetentionDigest(proof.Destination) {
		return false
	}
	if proof.Phase == compactLooseSeals {
		return r.validCompactLoosePlan(p)
	}
	if proof.Loose != nil || proof.Resume != nil || p.SealSlot != "" || p.SealManifest != "" || len(p.Keys) > compactDeletePageLimit {
		return false
	}
	prior := ""
	for _, ref := range p.Keys {
		if ref.Key <= prior || ref.ETag == "" || len(ref.ETag) > 256 || ref.Bytes == 0 ||
			ref.SHA256 == nil || *ref.SHA256 == (v2part.Digest{}) || !r.validCompactProofKey(p, ref) {
			return false
		}
		prior = ref.Key
	}
	return true
}

func (r *IntakeReclaimer) validCompactProofKey(plan intakeDeletePlan, ref intakeDeleteKey) bool {
	kind, ordinal := r.scope.classify(ref.Key)
	switch plan.Compact.Phase {
	case compactJournalProofs:
		return kind == retentionJournal && ref.Increment == nil && ref.First == ordinal && r.retiredBy(plan, ref)
	case compactCheckpointProofs:
		if kind != retentionCheckpoint || ref.Last != ordinal || ref.First <= plan.Before.Base.Through ||
			ref.First > ref.Last || ref.Last > plan.After.Through {
			return false
		}
		if strings.HasPrefix(ref.Key, r.scope.checkpointV1) {
			return ref.Increment == nil
		}
		return ref.Increment != nil && ref.Increment.Through == ordinal && ref.Increment.valid(ordinal) &&
			ref.Increment.Digest == *ref.SHA256 && ref.Key == intakeIncrementKey(r.checkpoint, r.owner, *ref.Increment)
	case compactBaseProofs:
		return kind == retentionUnknown && ref.Increment == nil && r.retiredBy(plan, ref)
	}
	return false
}

func (r *IntakeReclaimer) readCompactCohort(ctx context.Context, id string) (compactProofCohort, string, error) {
	cohort, packed, etag, err := r.readCompactEntry(ctx, id)
	if packed != nil {
		return cohort, "", ErrS3CatalogCoverage
	}
	return cohort, etag, err
}

func (r *IntakeReclaimer) readCompactEntry(ctx context.Context, id string) (compactProofCohort, *compactProofPair, string, error) {
	var cohort compactProofCohort
	raw, etag, err := r.read(ctx, r.compact.cohortBase+id, compactCohortBytes)
	if err != nil {
		return cohort, nil, "", err
	}
	if etag == "" || fmt.Sprintf("%x", sha256.Sum256(raw)) != id {
		return cohort, nil, "", ErrS3Corrupt
	}
	packed, err := decodeCompactPair(raw, r.binding)
	if packed != nil || err != nil {
		return cohort, packed, etag, err
	}
	if catalogJSON(raw, &cohort) != nil || cohort.Version != 1 ||
		cohort.Scope != r.binding || cohort.Epoch == (v2part.PartID{}) ||
		cohort.Observed.IsZero() || cohort.Seal == (v2part.Digest{}) ||
		len(cohort.Children) == 0 || len(cohort.Children) > compactProofLimit ||
		!r.validCompactTransition(cohort.Before, cohort.After) {
		return cohort, nil, "", errors.New("invalid compact proof cohort")
	}
	var previous compactProofPhase
	seen := make(map[string]bool, len(cohort.Children))
	for _, child := range cohort.Children {
		if child.Phase < compactJournalProofs || child.Phase > compactLooseSeals || child.Phase < previous ||
			!validRetentionDigest(child.Plan) || seen[child.Plan] {
			return cohort, nil, "", errors.New("invalid compact proof order")
		}
		previous, seen[child.Plan] = child.Phase, true
	}
	return cohort, nil, etag, nil
}

func (r *IntakeReclaimer) readCompactChild(ctx context.Context, cohort compactProofCohort, index int, id string) (intakeDeletePlan, string, error) {
	plan, etag, err := r.readPlan(ctx, r.planPrefix+id, id)
	if err != nil {
		return plan, "", err
	}
	var previous string
	if index > 0 {
		previous = cohort.Children[index-1].Plan
	}
	if plan.Before != cohort.Before || plan.After != cohort.After || plan.Epoch != cohort.Epoch ||
		plan.Seal != cohort.Seal || plan.Compact.Position != index || plan.Compact.Phase != cohort.Children[index].Phase ||
		plan.Compact.Previous != previous || plan.Observed.Before(cohort.Observed) ||
		(id == cohort.Children[index].Plan) != (plan.Supersedes == "") {
		return plan, "", errors.New("compact proof differs from its cohort")
	}
	return plan, etag, nil
}

type compactPlanDraft struct {
	key string
	raw []byte
}

func (r *IntakeReclaimer) stageCompactProofs(ctx context.Context, before IntakeCheckpointFrontier, after IntakeCheckpointBase,
	seal v2part.Digest, groups []IntakeRetiredGroup, links []IntakeRetiredLink, previous *io.SectionReader, archivePath func(uint64) string,
) error {
	if !r.validCompactTransition(before, after) {
		return ErrIntakeJournalConflict
	}
	if err := r.reconcileCompactPending(ctx, true); err != nil {
		return err
	}
	now, ownerRecord, err := r.observeOwner(ctx)
	if err != nil {
		return err
	}
	var plan intakeDeletePlan
	var catalog committedCatalog
	if err := r.withRoots(ctx, func(_ context.Context, roots IntakeRetentionRoots) error {
		proof := roots.compact
		state := proof.receipt.state.Compact
		if roots.Catalog != after.Catalog || state.Pending != "" || state.Base != before.Base ||
			!r.compactClockAgrees(now, proof.receipt.now) {
			return ErrS3CatalogCoverage
		}
		if _, err := proof.verifyRootRebind(before, after); err != nil {
			return err
		}
		catalog = proof.catalog
		plan = intakeDeletePlan{Version: 3, Scope: r.binding, Owner: r.owner, Epoch: r.lease.CheckpointEpoch(),
			Before: before, After: after, Seal: seal, Roots: roots.Digest, Observed: now, OwnerRecord: ownerRecord,
			Grace: max(state.Grace, intakeRetentionMinimumGrace+r.timeout),
			Compact: &compactProofPlan{PointerETag: proof.catalog.etag, Revision: proof.receipt.state.Revision,
				Floor: proof.receipt.state.Floor.Root, Destination: proof.destinationRoot}}
		return nil
	}); err != nil {
		return err
	}
	cohort := compactProofCohort{Version: 1, Scope: r.binding, Epoch: plan.Epoch, Before: before, After: after,
		Seal: seal, Observed: now}
	var children []compactPlanDraft
	addChild := func(phase compactProofPhase, keys []intakeDeleteKey) error {
		if len(children) == compactProofLimit {
			return ErrIntakeStockCredit
		}
		plan.Keys, plan.Compact.Phase, plan.Compact.Position = keys, phase, len(children)
		key, raw, err := r.encodePlan(plan)
		if err != nil {
			return err
		}
		id := strings.TrimPrefix(key, r.planPrefix)
		cohort.Children = append(cohort.Children, compactProofChild{Phase: phase, Plan: id})
		children = append(children, compactPlanDraft{key: key, raw: raw})
		plan.Compact.Previous = id
		return nil
	}
	if err := r.captureCompactProofs(ctx, before, after, groups, links, previous,
		func(phase compactProofPhase, refs []intakeDeleteKey) error {
			for batch := range slices.Chunk(refs, compactDeletePageLimit) {
				slices.SortFunc(batch, func(a, b intakeDeleteKey) int { return strings.Compare(a.Key, b.Key) })
				if err := addChild(phase, batch); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
		return err
	}
	if err := r.captureCompactLoose(ctx, catalog, before.Base, after, archivePath, func(loose compactLooseSeal, refs []intakeDeleteKey) error {
		plan.Compact.Loose = &loose
		plan.SealSlot = r.compact.publisher.sealKey(r.owner, loose.Last)
		plan.SealManifest = s3ObjectKey(plan.SealSlot, "manifest", loose.Manifest)
		slices.SortFunc(refs, func(a, b intakeDeleteKey) int {
			return compactLooseKeyOrder(plan.SealSlot, plan.SealManifest, a.Key, b.Key)
		})
		return addChild(compactLooseSeals, refs)
	}); err != nil {
		return err
	}
	raw, err := json.Marshal(cohort)
	if err != nil {
		return err
	}
	id := fmt.Sprintf("%x", sha256.Sum256(raw))
	key := r.compact.cohortBase + id
	if err := r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
		fence := roots.compact.fence
		state := fence.state
		proof := *state.Compact
		if proof.Pending != "" || proof.Base != before.Base || roots.Catalog != after.Catalog ||
			roots.compact.catalog.etag != plan.Compact.PointerETag || roots.Digest != plan.Roots ||
			roots.compact.destinationRoot != plan.Compact.Destination {
			return ErrS3CatalogCoverage
		}
		return r.fenced(call, before.Base, func(call context.Context) error {
			if len(proof.Committed) == compactProofLimit {
				if err := r.packCompactPair(call, &proof, -1, maxS3Time(now, roots.compact.receipt.now)); err != nil {
					return err
				}
			}
			if err := r.stock.reserve(key, uint64(len(raw)), stockReclamation); err != nil {
				return err
			}
			if err := r.readbackCompactMetadata(call, key, raw, compactCohortBytes); err != nil {
				return err
			}
			proof.Pending = id
			state.Compact = &proof
			return fence.update(call, state)
		})
	}); err != nil {
		return err
	}
	// The receipt names all children before the first child PUT. A
	// successor can clean up a partial attempt without listing data.
	for _, child := range children {
		if err := r.fenced(ctx, before.Base, func(call context.Context) error {
			if err := r.reservePlan(child.key, uint64(len(child.raw)), stockReclamation); err != nil {
				return err
			}
			return r.readbackCompactMetadata(call, child.key, child.raw, r.planLimit())
		}); err != nil {
			return err
		}
	}
	return nil
}

func (r *IntakeReclaimer) captureCompactProofs(ctx context.Context, before IntakeCheckpointFrontier, after IntakeCheckpointBase,
	groups []IntakeRetiredGroup, links []IntakeRetiredLink, previous *io.SectionReader, add func(compactProofPhase, []intakeDeleteKey) error,
) error {
	if len(groups)+len(links) > compactProofLimit*retentionPlanKeys {
		return ErrIntakeStockCredit
	}
	first := before.Base.Through + 1
	journal := make([]intakeDeleteKey, 0, len(groups))
	for _, group := range groups {
		if group.First != first || group.Last < first || group.Last > after.Through ||
			group.Last-first >= inputlog.MaxRequestGroup || group.Bytes == 0 || group.Bytes > MaxIntakeJournalBytes {
			return errors.New("compact proof splits or skips a journal group")
		}
		key := fmt.Sprintf("%srequest-%020d", r.scope.journal, first)
		ref, err := r.captureCompactJournal(ctx, key, group)
		if err != nil {
			return err
		}
		ref.First, ref.Last = first, group.Last
		journal = append(journal, ref)
		first = group.Last + 1
	}
	if first != after.Through+1 {
		return errors.New("compact proof does not cover the absorbed journal")
	}
	if err := add(compactJournalProofs, journal); err != nil {
		return err
	}
	checkpoints := make([]intakeDeleteKey, 0, len(links))
	last := after.Through
	for _, link := range links {
		if link.Through != last || link.First <= before.Base.Through || link.First > last ||
			link.BodyDigest == (v2part.Digest{}) || link.BodyBytes < 0 || link.BodyBytes > compactCheckpointObjectBytes {
			return errors.New("compact proof does not join the predecessor checkpoint chain")
		}
		key := intakeCheckpointKey(r.checkpoint, r.owner, last, link.Digest)
		var increment *IntakeCheckpointIncrement
		if link.Compressed {
			increment = &link.Increment
			key = intakeIncrementKey(r.checkpoint, r.owner, *increment)
		}
		size := link.BodyBytes
		if size == 0 {
			size = -1 // A legacy preparation receipt still pins the body digest.
		}
		ref, err := r.captureCompactObject(ctx, key, link.BodyDigest, size)
		if err != nil {
			return err
		}
		ref.First, ref.Last, ref.Increment = link.First, last, increment
		checkpoints = append(checkpoints, ref)
		last = link.First - 1
	}
	if last != before.Base.Through {
		return errors.New("compact proof does not cover the absorbed checkpoint links")
	}
	if err := add(compactCheckpointProofs, checkpoints); err != nil {
		return err
	}
	if !before.Base.Valid() {
		return nil
	}
	key := intakeBaseKey(r.checkpoint, r.owner, before.Base)
	refs := make([]intakeDeleteKey, 1)
	if err := walkIntakeBaseObjects(ctx, key, before.Base, previous, func(name string, raw []byte, digest v2part.Digest) error {
		ref, err := r.captureCompactObject(ctx, name, digest, int64(len(raw)))
		if err != nil {
			return err
		}
		if name == key {
			refs[0] = ref
		} else {
			refs = append(refs, ref)
		}
		return nil
	}); err != nil {
		return err
	}
	return add(compactBaseProofs, refs)
}

func (r *IntakeReclaimer) captureCompactJournal(ctx context.Context, key string, group IntakeRetiredGroup) (intakeDeleteKey, error) {
	if group.BodyDigest != (v2part.Digest{}) {
		return r.captureCompactObject(ctx, key, group.BodyDigest, int64(group.Bytes))
	}
	// Older links pin the frame boundaries but have no independent body
	// digest. Establish the initial identity by reading and parsing the frame.
	raw, etag, err := r.read(ctx, key, int64(group.Bytes))
	if err != nil {
		return intakeDeleteKey{}, err
	}
	records, err := inputlog.ParseRequestSegment(raw, group.First)
	if err != nil || uint64(len(records)) != group.Last-group.First+1 || uint64(len(raw)) != group.Bytes || etag == "" {
		return intakeDeleteKey{}, errors.Join(err, errors.New("compact proof differs from the committed journal frame"))
	}
	digest := sha256.Sum256(raw)
	return intakeDeleteKey{Key: key, ETag: etag, Bytes: group.Bytes, SHA256: &digest}, nil
}

func (r *IntakeReclaimer) captureCompactObject(ctx context.Context, key string, digest v2part.Digest, want int64) (intakeDeleteKey, error) {
	limit := want
	if limit < 0 {
		limit = compactCheckpointObjectBytes
	}
	// The catalog publisher and the journal are bound to the same primary S3 scope.
	source := r.compact.publisher.source
	if err := checkCatalogFence(ctx, source.timeout); err != nil {
		return intakeDeleteKey{}, err
	}
	head, err := source.headObjectChecksum(ctx, key)
	if err != nil {
		return intakeDeleteKey{}, err
	}
	input := &s3.GetObjectInput{Bucket: &source.bucket, Key: &key}
	if head != nil {
		length, etag := aws.ToInt64(head.ContentLength), aws.ToString(head.ETag)
		if pin, ok := fullObjectSHA256(head); ok && pin == digest && etag != "" && head.ContentLength != nil {
			if length <= 0 || length > limit || want >= 0 && length != want {
				return intakeDeleteKey{}, fmt.Errorf("%w: compact proof length differs at %q", ErrS3Corrupt, key)
			}
			return intakeDeleteKey{Key: key, ETag: etag, Bytes: uint64(length), SHA256: &digest}, nil
		}
		if etag != "" {
			input.IfMatch = head.ETag
		}
	}

	// A full-body hash verifies the pin even on endpoints without checksum
	// headers. A conditional GET binds the stream to any ETag seen on HEAD.
	j := r.lease.journal
	if err := checkCatalogFence(ctx, j.timeout); err != nil {
		return intakeDeleteKey{}, err
	}
	call, cancel := context.WithTimeout(ctx, j.timeout)
	defer cancel()
	out, err := j.client.GetObject(call, input)
	if err != nil {
		return intakeDeleteKey{}, err
	}
	hash := sha256.New()
	length, err := io.Copy(hash, io.LimitReader(out.Body, limit+1))
	err = errors.Join(err, out.Body.Close())
	etag := aws.ToString(out.ETag)
	if err != nil || length <= 0 || length > limit || want >= 0 && length != want || etag == "" ||
		input.IfMatch != nil && etag != *input.IfMatch || !bytes.Equal(hash.Sum(nil), digest[:]) {
		return intakeDeleteKey{}, errors.Join(err, fmt.Errorf("%w: compact proof identity differs at %q", ErrS3Corrupt, key))
	}
	return intakeDeleteKey{Key: key, ETag: etag, Bytes: uint64(length), SHA256: &digest}, nil
}

// CommitCompactCheckpoint checks the registered draft and pointer in the same
// registry fence as the owner CAS, then confirms and records its outcome.
func (r *IntakeReclaimer) CommitCompactCheckpoint(ctx context.Context, before IntakeCheckpointFrontier, after IntakeCheckpointBase) error {
	r.sweepMu.Lock()
	defer r.sweepMu.Unlock()
	if r.compact == nil || !r.validCompactTransition(before, after) {
		return ErrIntakeJournalConflict
	}
	receipt, err := r.compact.publisher.source.readCatalogState(ctx, r.compact.prefix)
	if err != nil {
		return err
	}
	state := receipt.state.Compact
	if state == nil || state.Pending == "" || state.Abandon || state.Binding != r.binding {
		return ErrS3CatalogCoverage
	}
	cohort, _, err := r.readCompactCohort(ctx, state.Pending)
	if err != nil {
		return err
	}
	if cohort.Epoch != r.lease.CheckpointEpoch() || !sameCompactFrontier(cohort.Before, before) || cohort.After != after {
		return ErrIntakeJournalConflict
	}
	var first intakeDeletePlan
	for i, child := range cohort.Children {
		plan, _, err := r.readCompactChild(ctx, cohort, i, child.Plan)
		if err != nil {
			return err
		}
		if i == 0 {
			first = plan
		}
	}
	r.lease.checkpoint.sealMu.Lock()
	defer r.lease.checkpoint.sealMu.Unlock()
	return r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
		proof := roots.compact
		actual := proof.fence.state.Compact
		if actual.Pending != state.Pending || actual.Abandon || actual.Base != before.Base ||
			roots.Catalog != after.Catalog || proof.catalog.etag != first.Compact.PointerETag ||
			proof.destinationRoot != first.Compact.Destination {
			return ErrS3CatalogCoverage
		}
		replacement, err := proof.verifyRootRebind(before, after)
		if err != nil {
			return err
		}
		if err := r.lease.commitCheckpointBase(call, before, after, replacement, func(ctx context.Context) error {
			return r.compact.publisher.source.catalogStillCurrent(ctx, r.compact.prefix, proof.catalog)
		}); err != nil {
			return err
		}
		return r.recordCompactCommit(call, proof, state.Pending, cohort)
	})
}

func sameCompactFrontier(a, b IntakeCheckpointFrontier) bool {
	a.Journal, b.Journal = 0, 0
	return a == b
}

func (r *IntakeReclaimer) recordCompactCommit(ctx context.Context, roots *compactProofRoots, id string, cohort compactProofCohort) error {
	now, _, err := r.observeOwner(ctx)
	if err != nil {
		return err
	}
	if !r.compactClockAgrees(now, roots.receipt.now) || now.Before(cohort.Observed) {
		return ErrS3CatalogCoverage
	}
	return r.fenced(ctx, cohort.After, func(call context.Context) error {
		fence := roots.fence
		state := fence.state
		proof := *state.Compact
		if proof.Pending != id || proof.Abandon || proof.Base != cohort.Before.Base {
			return ErrS3CatalogCoverage
		}
		proof.Committed = append(slices.Clone(proof.Committed), compactProofProgress{
			Cohort: id, Predecessor: cohort.Before.Base, Committed: maxS3Time(now, roots.receipt.now),
		})
		proof.Base, proof.SealedThrough, proof.Pending = cohort.After, cohort.Before.Checkpoint, ""
		state.Compact, state.Floor = &proof, roots.catalog.pointer
		return fence.update(call, state)
	})
}

func (r *IntakeReclaimer) compactClockAgrees(a, b time.Time) bool {
	skew := a.Sub(b)
	return !a.IsZero() && !b.IsZero() && skew <= r.timeout+time.Second && skew >= -r.timeout-time.Second
}

// Reconcile the exact pending outcome before authorizing any later rebase.
// A different claim may finish a committed transition, but cannot activate a
// draft whose owner never installed that particular full image.
func (r *IntakeReclaimer) reconcileCompactPending(ctx context.Context, replace bool) error {
	base := r.lease.CheckpointFrontier().Base
	receipt, err := r.compact.publisher.source.readCatalogState(ctx, r.compact.prefix)
	if err != nil {
		return err
	}
	proof := receipt.state.Compact
	if proof == nil || proof.Binding != r.binding || proof.ReadOnly {
		return ErrS3CatalogCoverage
	}
	if proof.Pending == "" {
		if base != proof.Base {
			return ErrS3CatalogCoverage
		}
		return nil
	}
	id := proof.Pending
	cohort, etag, err := r.readCompactCohort(ctx, id)
	if errors.Is(err, fs.ErrNotExist) && proof.Abandon && base == proof.Base {
		return r.clearCompactPending(ctx, base, id)
	}
	if err != nil {
		return err
	}
	switch base {
	case cohort.After:
		for i, child := range cohort.Children {
			if _, _, err := r.readCompactChild(ctx, cohort, i, child.Plan); err != nil {
				return err
			}
		}
		return r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
			return r.recordCompactCommit(call, roots.compact, id, cohort)
		})
	case cohort.Before.Base:
		if !replace && !proof.Abandon && cohort.Epoch == r.lease.CheckpointEpoch() {
			return nil
		}
		return r.abandonCompactPending(ctx, base, id, etag, cohort)
	default:
		return ErrS3CatalogCoverage
	}
}

func (r *IntakeReclaimer) abandonCompactPending(ctx context.Context, base IntakeCheckpointBase, id, etag string,
	cohort compactProofCohort,
) error {
	if err := r.updateCompactRegistry(ctx, base, func(proof *compactProofRegistry) error {
		if proof.Pending != id || proof.Base != base {
			return ErrS3CatalogCoverage
		}
		proof.Abandon = true
		return nil
	}); err != nil {
		return err
	}
	for i, child := range cohort.Children {
		key := r.planPrefix + child.Plan
		_, tag, err := r.readCompactChild(ctx, cohort, i, child.Plan)
		if err := r.cleanCompactPlanMetadata(ctx, base, key, tag, err); err != nil {
			return err
		}
	}
	if err := r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
		return r.removeCompactCohort(call, base, id, etag, roots.Held)
	}); err != nil {
		return err
	}
	return r.clearCompactPending(ctx, base, id)
}

func (r *IntakeReclaimer) clearCompactPending(ctx context.Context, base IntakeCheckpointBase, id string) error {
	return r.updateCompactRegistry(ctx, base, func(proof *compactProofRegistry) error {
		if proof.Pending != id || !proof.Abandon {
			return ErrS3CatalogCoverage
		}
		proof.Pending, proof.Abandon = "", false
		return nil
	})
}

func (r *IntakeReclaimer) updateCompactRegistry(ctx context.Context, base IntakeCheckpointBase,
	update func(*compactProofRegistry) error,
) error {
	return r.withRoots(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
		return r.fenced(call, base, func(call context.Context) error {
			fence := roots.compact.fence
			state := fence.state
			proof := *state.Compact
			proof.Committed = slices.Clone(proof.Committed)
			if err := update(&proof); err != nil {
				return err
			}
			state.Compact = &proof
			return fence.update(call, state)
		})
	})
}

func (r *IntakeReclaimer) removeCompactCohort(ctx context.Context, base IntakeCheckpointBase, id, etag string, held map[string]struct{}) error {
	key := r.compact.cohortBase + id
	if _, ok := held[key]; ok {
		return ErrS3CatalogCoverage
	}
	return r.fenced(ctx, base, func(call context.Context) error {
		return r.deleteMetadata(call, key, etag)
	})
}

// Compact receipts use the canonical JSON encoding and the immutable
// content digest. Validate readback even after a successful metadata PUT.
func (r *IntakeReclaimer) readbackCompactMetadata(ctx context.Context, key string, raw []byte, limit int64) error {
	if err := r.putImmutable(ctx, key, raw, limit); err != nil {
		return err
	}
	stored, etag, err := r.read(ctx, key, limit)
	if err != nil || etag == "" || !bytes.Equal(stored, raw) {
		return errors.Join(err, ErrS3Corrupt)
	}
	return nil
}
