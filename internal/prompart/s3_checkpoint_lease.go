package prompart

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// Allow the catalog digests, maximum-width ordinals and retained extent.
const intakeCheckpointOwnerLimit = 768

// IntakeCheckpointFrontier tracks the journal tail and the published
// checkpoint chain. The owner record snapshots the journal tail when it is
// renewed, checkpointed or released. Its recorded journal sequence is a lower
// bound, since later groups can be durable before the next owner update.
type IntakeCheckpointFrontier struct {
	Owner            v2part.PartID
	Journal          uint64
	Checkpoint       uint64
	Digest           v2part.Digest
	Increment        IntakeCheckpointIncrement
	Base             IntakeCheckpointBase
	RetainedBeforeMS int64 `json:",omitempty"` // The lower bound is inclusive.
}

type intakeCheckpointLease struct {
	mu      sync.Mutex
	sealMu  sync.Mutex // Serializes seal publication with a namespace closure.
	binding v2part.Digest
	epoch   v2part.PartID
	IntakeCheckpointFrontier
}

func (s *IntakeJournal) ClaimCheckpoint(ctx context.Context, binding v2part.Digest, owner v2part.PartID, requireExisting bool) (*IntakeJournalLease, error) {
	local := owner != (v2part.PartID{})
	if !local {
		if _, err := rand.Read(owner[:]); err != nil {
			return nil, err
		}
	}
	checkpoint := &intakeCheckpointLease{binding: binding, IntakeCheckpointFrontier: IntakeCheckpointFrontier{Owner: owner}}
	if _, err := rand.Read(checkpoint.epoch[:]); err != nil {
		return nil, err
	}
	return s.claim(ctx, checkpoint, local, requireExisting)
}

func (c *intakeCheckpointLease) appendOwner(body []byte) []byte {
	if b := c.Base; b.Through != 0 {
		a := c.Increment
		version := 3
		if b.Catalog != (IntakeCatalogAnchor{}) {
			version = 4
		}
		if b.FirstLoose != 0 {
			version = 5
		}
		if c.RetainedBeforeMS != 0 {
			version = 6
		}
		if b.Compact {
			version = 7
			if c.RetainedBeforeMS != 0 {
				version = 8
			}
		}
		body = fmt.Appendf(body, " checkpoint-v%d %x %x %d %d %x %d %x %x %d %x %x", version,
			c.binding, c.Owner, c.Journal, c.Checkpoint, c.Digest, a.Through, a.Digest, a.Epoch,
			b.Through, b.Link, b.Digest)
		if version >= 4 {
			body = fmt.Appendf(body, " %x %x %d", b.Catalog.Scope, b.Catalog.Root, b.Catalog.Through)
		}
		if version >= 5 {
			body = fmt.Appendf(body, " %d", b.FirstLoose)
		}
		if version == 6 || version == 8 {
			body = fmt.Appendf(body, " %d", c.RetainedBeforeMS)
		}
		return body
	}
	if a := c.Increment; a.Through != 0 {
		return fmt.Appendf(body, " checkpoint-v2 %x %x %d %d %x %d %x %x",
			c.binding, c.Owner, c.Journal, c.Checkpoint, c.Digest, a.Through, a.Digest, a.Epoch)
	}
	return fmt.Appendf(body, " checkpoint-v1 %x %x %d %d %x", c.binding, c.Owner, c.Journal, c.Checkpoint, c.Digest)
}

func parseIntakeCheckpointOwner(token string, c *intakeCheckpointLease, local bool) (string, error) {
	token, record, versioned := strings.Cut(token, " ")
	if !versioned {
		if c != nil && !local {
			return "", errors.New("initial Prometheus S3 checkpoint activation requires the existing owner's cache")
		}
		return token, nil
	}
	fields := strings.Split(record, " ")
	if c == nil {
		return "", errors.New("Prometheus S3 journal requires its bound intake checkpoint")
	}
	v1 := len(fields) == 6 && fields[0] == "checkpoint-v1"
	v2 := len(fields) == 9 && fields[0] == "checkpoint-v2"
	v3 := len(fields) == 12 && fields[0] == "checkpoint-v3"
	v4 := len(fields) == 15 && fields[0] == "checkpoint-v4"
	v5 := len(fields) == 16 && fields[0] == "checkpoint-v5"
	v6 := len(fields) == 17 && fields[0] == "checkpoint-v6"
	v7 := len(fields) == 16 && fields[0] == "checkpoint-v7"
	v8 := len(fields) == 17 && fields[0] == "checkpoint-v8"
	if (!v1 && !v2 && !v3 && !v4 && !v5 && !v6 && !v7 && !v8) || fields[1] != hex.EncodeToString(c.binding[:]) {
		return "", errors.New("invalid or mismatched Prometheus S3 intake checkpoint binding")
	}
	var f IntakeCheckpointFrontier
	n, ownerErr := hex.Decode(f.Owner[:], []byte(fields[2]))
	journal, journalErr := strconv.ParseUint(fields[3], 10, 64)
	checkpoint, checkpointErr := strconv.ParseUint(fields[4], 10, 64)
	m, digestErr := hex.Decode(f.Digest[:], []byte(fields[5]))
	if ownerErr != nil || n != len(f.Owner) || f.Owner == (v2part.PartID{}) ||
		local && f.Owner != c.Owner || journalErr != nil || checkpointErr != nil ||
		checkpoint > journal || digestErr != nil || m != len(f.Digest) ||
		(checkpoint == 0) != (f.Digest == (v2part.Digest{})) {
		return "", errors.New("invalid Prometheus S3 intake checkpoint frontier or owner ID")
	}
	if !v1 {
		a := &f.Increment
		through, err := strconv.ParseUint(fields[6], 10, 64)
		a.Through = through
		n, digestErr := hex.Decode(a.Digest[:], []byte(fields[7]))
		m, epochErr := hex.Decode(a.Epoch[:], []byte(fields[8]))
		if err != nil || digestErr != nil || n != len(a.Digest) || epochErr != nil || m != len(a.Epoch) ||
			(v2 && a.Through == 0) || !a.valid(checkpoint) {
			return "", errors.New("invalid Prometheus S3 incremental checkpoint anchor")
		}
	}
	if v3 || v4 || v5 || v6 || v7 || v8 {
		b := &f.Base
		through, err := strconv.ParseUint(fields[9], 10, 64)
		b.Through, b.Compact = through, v7 || v8
		n, linkErr := hex.Decode(b.Link[:], []byte(fields[10]))
		m, digestErr := hex.Decode(b.Digest[:], []byte(fields[11]))
		if v4 || v5 || v6 || v7 || v8 {
			scope, scopeOK := catalogDigest(fields[12])
			root, rootOK := catalogDigest(fields[13])
			floor, floorErr := strconv.ParseUint(fields[14], 10, 64)
			b.Catalog = IntakeCatalogAnchor{Scope: scope, Root: root, Through: floor}
			if !scopeOK || !rootOK || floorErr != nil {
				return "", errors.New("invalid Prometheus S3 checkpoint catalog anchor")
			}
		}
		if v5 || v6 || v7 || v8 {
			first, err := strconv.ParseUint(fields[15], 10, 64)
			if err != nil || first == 1 || v5 && first == 0 {
				return "", errors.New("invalid Prometheus S3 first loose seal ordinal")
			}
			b.FirstLoose = first
		}
		if v6 || v8 {
			retained, err := strconv.ParseInt(fields[16], 10, 64)
			if err != nil || retained <= 0 {
				return "", errors.New("invalid Prometheus S3 retained extent")
			}
			f.RetainedBeforeMS = retained
		}
		if err != nil || linkErr != nil || n != len(b.Link) || digestErr != nil || m != len(b.Digest) ||
			!b.Valid() || through > checkpoint || through == checkpoint && b.Link != f.Digest ||
			f.Increment.Through != 0 && f.Increment.Through <= through {
			return "", errors.New("invalid Prometheus S3 full checkpoint anchor")
		}
	}
	f.Journal, f.Checkpoint = journal, checkpoint
	c.IntakeCheckpointFrontier = f
	return token, nil
}

// commitCatalogExpiry preserves the recovery base while making the policy
// decision durable. The catalog fence serializes subsequent pointer swaps.
func (l *IntakeJournalLease) commitCatalogExpiry(ctx context.Context, expected IntakeCheckpointFrontier, beforeMS int64, compact bool) error {
	c := l.checkpoint
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.Base.Compact != compact || c.Base != expected.Base || c.RetainedBeforeMS != expected.RetainedBeforeMS ||
		c.Base.Catalog == (IntakeCatalogAnchor{}) || beforeMS < c.RetainedBeforeMS {
		return ErrIntakeJournalConflict
	}
	if err := checkCatalogFence(ctx, l.journal.timeout); err != nil {
		return err
	}
	if beforeMS > c.RetainedBeforeMS {
		if err := l.advanceCheckpointOwner(ctx, func(c *intakeCheckpointLease) { c.RetainedBeforeMS = beforeMS }); err != nil {
			return err
		}
	}
	return l.verifyCheckpointOwner(ctx)
}

func (l *IntakeJournalLease) replaceExpiredCatalogAnchor(ctx context.Context, expected IntakeCheckpointFrontier, next IntakeCatalogAnchor) error {
	c := l.checkpoint
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.Base.Compact || c.Base != expected.Base || c.RetainedBeforeMS != expected.RetainedBeforeMS ||
		next.Scope != c.Base.Catalog.Scope || next.Through < c.Base.Catalog.Through ||
		!next.valid(c.Base.Through) {
		return ErrIntakeJournalConflict
	}
	if err := checkCatalogFence(ctx, l.journal.timeout); err != nil {
		return err
	}
	if err := l.advanceCheckpointOwner(ctx, func(c *intakeCheckpointLease) { c.Base.Catalog = next }); err != nil {
		return err
	}
	return l.verifyCheckpointOwner(ctx)
}

func (l *IntakeJournalLease) confirmOwnerUpdate(ctx context.Context, body []byte, putErr error) (string, error) {
	out, err := l.journal.get(ctx, "owner")
	if err != nil {
		return "", errors.Join(putErr, err)
	}
	actual, err := readIntakeObject(out, intakeCheckpointOwnerLimit)
	if err != nil {
		return "", errors.Join(putErr, err)
	}
	if etag := aws.ToString(out.ETag); bytes.Equal(body, actual) && etag != "" {
		return etag, nil
	}
	return "", putErr
}

func (l *IntakeJournalLease) CheckpointFrontier() IntakeCheckpointFrontier {
	l.checkpoint.mu.Lock()
	defer l.checkpoint.mu.Unlock()
	return l.checkpoint.IntakeCheckpointFrontier
}

// CommitCheckpointGroup obtains the immutable journal receipt within the
// owner proof window and returns the SHA-256 used for that PUT. The first
// group also advances the owner record.
func (l *IntakeJournalLease) CommitCheckpointGroup(ctx context.Context, name string, first, last uint64, frame []byte) (v2part.Digest, error) {
	c := l.checkpoint
	c.mu.Lock()
	defer c.mu.Unlock()
	if first == 0 || first-1 != c.Journal || last < first || last == ^uint64(0) {
		return v2part.Digest{}, ErrIntakeJournalConflict
	}
	if l.reclaim != nil {
		if l.reclaim.closed {
			return v2part.Digest{}, ErrIntakeFenced
		}
		if err := l.reclaim.stock.commitJournal(l.journal.base+name, uint64(len(frame))); err != nil {
			return v2part.Digest{}, err
		}
	}
	pin, err := l.commit(ctx, name, frame)
	if err != nil {
		return v2part.Digest{}, err
	}
	if err := l.setJournalFrontier(ctx, last); err != nil {
		return v2part.Digest{}, err
	}
	return pin, nil
}

// RecoverJournalFrontier adopts the contiguous tail after archive verification
// and replay.
func (l *IntakeJournalLease) RecoverJournalFrontier(ctx context.Context, last uint64) error {
	l.checkpoint.mu.Lock()
	defer l.checkpoint.mu.Unlock()
	if last < l.checkpoint.Journal {
		return fmt.Errorf("recovered Prometheus sequence %d is behind recorded S3 journal frontier %d", last, l.checkpoint.Journal)
	}
	if err := l.check(ctx); err != nil {
		return err
	}
	return l.setJournalFrontier(ctx, last)
}

func (l *IntakeJournalLease) setJournalFrontier(ctx context.Context, last uint64) error {
	// Persist the transition out of the empty journal before acknowledging
	// it. Recovery can then distinguish a missing first group from empty
	// startup, even when no local copy or later group exists.
	if l.checkpoint.Journal == 0 && last != 0 {
		return l.advanceCheckpointOwner(ctx, func(c *intakeCheckpointLease) { c.Journal = last })
	}
	l.checkpoint.Journal = last
	return nil
}

// CheckpointEpoch names this ownership claim and stays fixed across lease renewals.
func (l *IntakeJournalLease) CheckpointEpoch() v2part.PartID {
	return l.checkpoint.epoch
}

func (l *IntakeJournalLease) CommitCheckpoint(ctx context.Context, first, last uint64, prior, digest v2part.Digest, increment IntakeCheckpointIncrement) error {
	c := l.checkpoint
	c.mu.Lock()
	defer c.mu.Unlock()
	if first == 0 || first-1 != c.Checkpoint || last < first || last > c.Journal ||
		prior != c.Digest || digest == (v2part.Digest{}) ||
		increment != (IntakeCheckpointIncrement{}) && (!increment.valid(last) ||
			increment.Through != last || increment.Epoch != c.epoch) {
		return errors.New("noncontiguous Prometheus S3 intake checkpoint")
	}
	return l.advanceCheckpointOwner(ctx, func(c *intakeCheckpointLease) {
		c.Checkpoint, c.Digest = last, digest
		if increment.Through != 0 {
			c.Increment = increment
		}
	})
}

// CommitCheckpointBase replaces the recovery prefix at the currently committed
// seal. The expected checkpoint fences preparers while the current journal
// tail (which can advance during preparation) supplies the new owner record.
func (l *IntakeJournalLease) CommitCheckpointBase(ctx context.Context, expected IntakeCheckpointFrontier, base IntakeCheckpointBase) error {
	return l.commitCheckpointBase(ctx, expected, base, false, nil)
}

func (l *IntakeJournalLease) commitCheckpointBase(ctx context.Context, expected IntakeCheckpointFrontier, base IntakeCheckpointBase, replacement bool,
	verify func(context.Context) error,
) error {
	c := l.checkpoint
	c.mu.Lock()
	defer c.mu.Unlock()
	sameCompactBase := base.Compact && base.Through == c.Base.Through
	atCheckpoint := base.Through == c.Checkpoint && base.Link == c.Digest
	if c.Owner != expected.Owner || c.RetainedBeforeMS != expected.RetainedBeforeMS || c.Checkpoint != expected.Checkpoint || c.Digest != expected.Digest ||
		c.Increment != expected.Increment || c.Base != expected.Base || !base.Valid() ||
		(!atCheckpoint && (!sameCompactBase || base.Link != c.Base.Link)) || c.Checkpoint > c.Journal ||
		(base.Catalog != (IntakeCatalogAnchor{})) != (verify != nil) ||
		!canAdvanceCheckpointBase(c.Base, base, c.RetainedBeforeMS) && !(replacement && sameCompactRootBoundary(c.Base, base)) {
		return ErrIntakeJournalConflict
	}
	if verify != nil {
		call, cancel := context.WithTimeout(ctx, min(l.journal.timeout, intakeLeaseSafe-l.elapsed()))
		err := verify(call)
		cancel()
		if err != nil {
			return err
		}
	}
	if err := checkCatalogFence(ctx, l.journal.timeout); err != nil {
		return err
	}
	err := l.advanceCheckpointOwner(ctx, func(c *intakeCheckpointLease) {
		c.Base = base
		if !sameCompactBase {
			c.Increment = IntakeCheckpointIncrement{}
		}
	})
	if err != nil || verify == nil {
		return err
	}
	return l.verifyCheckpointOwner(ctx)
}

func canAdvanceCheckpointBase(old, next IntakeCheckpointBase, retainedBeforeMS int64) bool {
	if next.Compact {
		if old.FirstLoose != 0 && !old.Compact || next.Through < old.Through {
			return false
		}
		return !old.Compact || next.Catalog.Scope == old.Catalog.Scope &&
			(next.Catalog.Through > old.Catalog.Through ||
				next.Catalog == old.Catalog && next.Through > old.Through ||
				sameCompactRootBoundary(old, next) && retainedBeforeMS > 0)
	}
	return !old.Compact && next.Through > old.Through && next.FirstLoose == old.FirstLoose &&
		(old.Catalog == (IntakeCatalogAnchor{}) ||
			next.Catalog.Scope == old.Catalog.Scope && next.Catalog.Through >= old.Catalog.Through)
}

func sameCompactRootBoundary(old, next IntakeCheckpointBase) bool {
	return old.Compact && next.Compact && old.Through == next.Through && old.Link == next.Link &&
		old.Digest != next.Digest && old.FirstLoose == next.FirstLoose &&
		old.Catalog.Scope == next.Catalog.Scope && old.Catalog.Through == next.Catalog.Through &&
		old.Catalog.Root != next.Catalog.Root
}

// commitSealRetirement changes only the recovery and publication binding of
// the existing full base. It preserves any checkpoint or journal suffix.
func (l *IntakeJournalLease) commitSealRetirement(ctx context.Context, expected, base IntakeCheckpointBase, verify func(context.Context) error) error {
	c := l.checkpoint
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.Base.Compact || c.Base != expected || !base.Valid() || base.Through != expected.Through ||
		base.Link != expected.Link || base.Digest != expected.Digest ||
		base.FirstLoose != base.Through+1 || base.FirstLoose <= expected.FirstLoose {
		return ErrIntakeJournalConflict
	}
	if err := verify(ctx); err != nil {
		return err
	}
	if err := checkCatalogFence(ctx, l.journal.timeout); err != nil {
		return err
	}
	if err := l.advanceCheckpointOwner(ctx, func(c *intakeCheckpointLease) { c.Base = base }); err != nil {
		return err
	}
	return l.verifyCheckpointOwner(ctx)
}

func (l *IntakeJournalLease) verifyCheckpointOwner(ctx context.Context) error {
	call, cancel := context.WithTimeout(ctx, l.journal.timeout)
	defer cancel()
	out, err := l.journal.get(call, "owner")
	if err != nil {
		return err
	}
	raw, err := readIntakeObject(out, intakeCheckpointOwnerLimit)
	if err != nil {
		return err
	}
	state, token, active := strings.Cut(string(raw), " ")
	if !active || state != "active" || aws.ToString(out.ETag) != l.etag {
		return ErrIntakeFenced
	}
	checkpoint := &intakeCheckpointLease{binding: l.checkpoint.binding}
	if _, err := parseIntakeCheckpointOwner(token, checkpoint, false); err != nil {
		return err
	}
	if checkpoint.IntakeCheckpointFrontier != l.checkpoint.IntakeCheckpointFrontier {
		return ErrIntakeJournalConflict
	}
	return nil
}

func (l *IntakeJournalLease) advanceCheckpointOwner(ctx context.Context, advance func(*intakeCheckpointLease)) error {
	if l.elapsed() >= intakeLeaseSafe {
		return ErrIntakeFenced
	}
	ctx, cancel := context.WithTimeout(ctx, min(l.journal.timeout, intakeLeaseSafe-l.elapsed()))
	defer cancel()
	old := l.checkpoint.IntakeCheckpointFrontier
	advance(l.checkpoint)
	if err := l.update(ctx, "active"); err != nil {
		l.checkpoint.IntakeCheckpointFrontier = old
		if intakePrecondition(err) {
			return errors.Join(ErrIntakeFenced, err)
		}
		return err
	}
	return nil
}

// SealCommitContext fences the final G60 visibility PUT. Large immutable
// payloads can upload without holding the lease lock or delaying intake.
func (l *IntakeJournalLease) SealCommitContext(ctx context.Context) (context.Context, context.CancelFunc, error) {
	l.checkpoint.mu.Lock()
	defer l.checkpoint.mu.Unlock()
	if err := l.check(ctx); err != nil {
		return nil, nil, err
	}
	call, cancel := context.WithTimeout(ctx, min(l.journal.timeout, intakeLeaseSafe-l.elapsed()))
	return call, cancel, nil
}

// CatalogCommitContext holds the owner fence for the pointer PUT and its
// receipt. The expensive generation uploads happen before this section.
func (l *IntakeJournalLease) CatalogCommitContext(ctx context.Context) (context.Context, context.CancelFunc, error) {
	l.checkpoint.mu.Lock()
	if err := l.check(ctx); err != nil {
		l.checkpoint.mu.Unlock()
		return nil, nil, err
	}
	call, cancel := context.WithTimeout(ctx, min(l.journal.timeout, intakeLeaseSafe-l.elapsed()))
	return call, func() {
		cancel()
		l.checkpoint.mu.Unlock()
	}, nil
}
