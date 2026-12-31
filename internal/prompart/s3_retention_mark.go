package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const (
	intakeRetentionMinimumGrace = 24*time.Hour + intakeLeaseSafe + time.Second
	retentionPlanKeys           = 128
	retentionPlanLimit          = 256 << 10
	retentionCursorLimit        = 1024
	retentionMarkLimit          = 256
	compactMarkBytes            = 1024
)

// IntakeRetentionRoots describes every external reference to proofs in the
// owner scope, including rollback, readers, static pins and pending copies.
// The provider keeps the snapshot valid until visit returns, fencing new pins
// and root publication against deletion. The release configuration has no
// provider until the reader catalog and the cut matrix qualify reclamation.
type IntakeRetentionRoots struct {
	Digest         v2part.Digest
	Held           map[string]struct{}
	CatalogThrough uint64
	SealThrough    uint64 // Verified identical query coverage at both endpoints.
	Catalog        IntakeCatalogAnchor
	expiry         *catalogExpiryRoots
	compact        *compactProofRoots
}

type IntakeRetentionGuard func(ctx context.Context, visit func(context.Context, IntakeRetentionRoots) error) error

type IntakeRetiredGroup struct {
	First, Last, Bytes uint64
	BodyDigest         v2part.Digest `json:",omitzero"` // Zero for a legacy checkpoint without a journal pin.
}

type IntakeRetiredLink struct {
	Through    uint64
	Digest     v2part.Digest
	Compressed bool
	BodyDigest v2part.Digest // SHA-256 of the authenticated stored representation.
	BodyBytes  int64         `json:",omitempty"`
	First      uint64
	Increment  IntakeCheckpointIncrement
}

// IntakeReclaimer is bound to the current checkpoint lease and publisher.
// Open it before either component starts accepting writes or publication.
type IntakeReclaimer struct {
	lease                              *IntakeJournalLease
	scope                              s3RetentionScope
	binding                            v2part.Digest
	owner                              v2part.PartID
	checkpoint, basePrefix, planPrefix string
	publicationPrefixes                []string
	sealCatalog                        string
	expiryCatalog                      string
	expiryCursor                       string
	orphanRootCursor                   string
	sealDraft                          intakeDeletePlan
	timeout                            time.Duration
	guard                              IntakeRetentionGuard
	stock                              intakeStock
	sweepMu                            sync.Mutex
	compact                            *compactProofReclaimer
	managedExpiry                      *compactProofReclaimer
	compactOrphanCursors               [2]string
	compactChildrenAbsent              map[string]bool
	draft                              intakeDeletePlan // Stable inputs for retries of one rebase.
	closed                             bool             // protected by the checkpoint lease mutex
}

// EnableIntakeReclaim is wired only by the daemon's private test constructor.
// Its object namespace must be dedicated and never versioned.
func (l *IntakeJournalLease) EnableIntakeReclaim(ctx context.Context, publisher *S3BlockPublisher, checkpoint string, binding v2part.Digest, budget IntakeStockBudget, guard IntakeRetentionGuard, sealCatalog string) (*IntakeReclaimer, error) {
	return l.enableIntakeReclaim(ctx, publisher, checkpoint, binding, budget, guard, sealCatalog, nil)
}

func (l *IntakeJournalLease) enableIntakeReclaim(ctx context.Context, publisher *S3BlockPublisher, checkpoint string,
	binding v2part.Digest, budget IntakeStockBudget, guard IntakeRetentionGuard, sealCatalog string, compact *compactProofReclaimer,
) (*IntakeReclaimer, error) {
	if l.checkpoint == nil || l.reclaim != nil || publisher == nil || publisher.reclaim != nil ||
		!validBlockUploadsPrefix(checkpoint) || binding == (v2part.Digest{}) || guard == nil ||
		sealCatalog != "" && !validBlockUploadsPrefix(sealCatalog) {
		return nil, errors.New("invalid Prometheus S3 proof reclamation configuration")
	}
	if err := budget.Validate(); err != nil {
		return nil, fmt.Errorf("invalid Prometheus S3 proof reclamation configuration: %w", err)
	}
	owner := l.CheckpointFrontier().Owner
	ownerPrefix := hex.EncodeToString(owner[:]) + "/"
	r := &IntakeReclaimer{lease: l, binding: binding, checkpoint: checkpoint, owner: owner,
		timeout: max(l.journal.timeout, publisher.source.timeout), guard: guard, sealCatalog: sealCatalog, compact: compact,
		scope: newS3RetentionScope(&s3RetentionProof{owner: owner, journalBase: l.journal.base,
			checkpoint: checkpoint, seals: publisher.prefix}),
		basePrefix: "prom-intake-checkpoint-base-v1/" + checkpoint + "/" + ownerPrefix,
		planPrefix: l.journal.base + "retention-v1/" + ownerPrefix + "plan/",
		stock:      intakeStock{budget: budget, keys: make(map[string]uint64)},
	}
	r.publicationPrefixes = []string{r.scope.checkpointV1, r.scope.checkpointV2, r.basePrefix,
		r.scope.seals, "prom-pub-v1/" + hex.EncodeToString([]byte(r.scope.seals))}
	if sealCatalog != "" {
		r.publicationPrefixes = append(r.publicationPrefixes, catalogRoot+sealCatalog+"/retirement/"+ownerPrefix)
	}
	if compact != nil {
		root := catalogRoot + compact.prefix + "/"
		shard := hex.EncodeToString([]byte(root + "generation/"))
		r.publicationPrefixes = append(r.publicationPrefixes, root, "prom-pub-v1/"+shard)
	}
	if err := r.verifyBucket(ctx); err != nil {
		return nil, err
	}
	if err := r.settlePredecessor(ctx); err != nil {
		return nil, err
	}
	if err := r.loadStock(ctx); err != nil {
		return nil, fmt.Errorf("reconstruct Prometheus S3 owner stock: %w", err)
	}
	l.reclaim, publisher.reclaim = r, r
	return r, nil
}

func (r *IntakeReclaimer) verifyBucket(ctx context.Context) error {
	j := r.lease.journal
	if r.compact != nil {
		if err := checkCatalogFence(ctx, j.timeout); err != nil {
			return err
		}
	}
	call, cancel := context.WithTimeout(ctx, j.timeout)
	defer cancel()
	out, err := j.client.GetBucketVersioning(call, &s3.GetBucketVersioningInput{Bucket: &j.bucket})
	if err != nil {
		return fmt.Errorf("verify S3 retention bucket versioning: %w", err)
	}
	if out.Status != "" || out.MFADelete != "" {
		return errors.New("S3 proof reclamation requires a never-versioned bucket")
	}
	return nil
}

type intakeDeleteKey struct {
	Key         string
	ETag        string
	Bytes       uint64
	First, Last uint64                     // Journal group bounds from the authenticated checkpoint.
	SHA256      *v2part.Digest             `json:",omitempty"`
	Increment   *IntakeCheckpointIncrement `json:",omitempty"`
}

type intakeDeletePlan struct {
	Version      int
	Scope        v2part.Digest
	Owner, Epoch v2part.PartID
	Before       IntakeCheckpointFrontier
	After        IntakeCheckpointBase
	Seal, Roots  v2part.Digest
	OwnerRecord  v2part.Digest
	SealSlot     string                 `json:",omitempty"`
	SealManifest string                 `json:",omitempty"`
	Expiry       *catalogExpiryIdentity `json:",omitempty"`
	Compact      *compactProofPlan      `json:",omitempty"`
	Supersedes   string
	Observed     time.Time // S3 owner observation while capturing the proof.
	Grace        time.Duration
	Keys         []intakeDeleteKey
}

func (r *IntakeReclaimer) validPlan(p intakeDeletePlan) bool {
	if r.compact != nil || p.Compact != nil {
		return r.validCompactPlan(p)
	}
	if p.Expiry != nil || r.expiryCatalog != "" {
		return r.validExpiryPlan(p)
	}
	if p.Version != 1 || p.Scope != r.binding || p.Owner != r.owner ||
		p.Epoch == (v2part.PartID{}) || p.Owner != p.Before.Owner ||
		!p.After.Valid() || p.Before.Journal < p.Before.Checkpoint || p.Seal == (v2part.Digest{}) ||
		p.Roots == (v2part.Digest{}) || p.OwnerRecord == (v2part.Digest{}) || p.Observed.IsZero() ||
		p.Grace < intakeRetentionMinimumGrace || len(p.Keys) == 0 || len(p.Keys) > retentionPlanKeys ||
		p.Supersedes != "" && !validRetentionDigest(p.Supersedes) {
		return false
	}
	if p.SealSlot != "" {
		last := retentionOrdinal(p.SealSlot, r.scope.seals)
		kind, ordinal := r.scope.classify(p.SealManifest)
		if last == 0 || kind != retentionManifest || ordinal != last ||
			!p.Before.Base.Valid() || p.After.Through != p.Before.Base.Through ||
			p.After.Digest != p.Before.Base.Digest || p.After.Link != p.Before.Base.Link ||
			p.After.FirstLoose != p.After.Through+1 || p.After.FirstLoose <= p.Before.Base.FirstLoose {
			return false
		}
	} else if p.SealManifest != "" || p.Before.Base.Through >= p.After.Through || p.Before.Checkpoint != p.After.Through ||
		p.Before.Digest != p.After.Link || p.After.FirstLoose != p.Before.Base.FirstLoose {
		return false
	}
	priorKey := ""
	for _, ref := range p.Keys {
		if ref.Key <= priorKey || ref.ETag == "" || len(ref.ETag) > 256 || ref.Bytes == 0 ||
			!r.retiredBy(p, ref) {
			return false
		}
		priorKey = ref.Key
	}
	return true
}

func (r *IntakeReclaimer) retiredBy(p intakeDeletePlan, ref intakeDeleteKey) bool {
	kind, ordinal := r.scope.classify(ref.Key)
	if p.SealSlot != "" {
		return kind >= retentionSlot && kind <= retentionLate && ref.First >= max(1, p.Before.Base.FirstLoose) &&
			ref.First <= ref.Last && ref.Last == ordinal && ordinal < p.After.FirstLoose &&
			p.SealSlot == r.scope.seals+sealSequence(ordinal)
	}
	proof := S3RetentionPlan{Base: p.After.Through}
	switch kind {
	case retentionJournal:
		return ref.First == ordinal && ordinal > p.Before.Base.Through &&
			proof.retentionReason(s3RetentionObject{groupLast: ref.Last, release: retentionRebased}, kind, ordinal) != ""
	case retentionCheckpoint:
		return ref.First == 0 && ref.Last == 0 && ordinal > p.Before.Base.Through &&
			proof.retentionReason(s3RetentionObject{release: retentionRebased}, kind, ordinal) != ""
	}
	if ref.First != 0 || ref.Last != 0 || !p.Before.Base.Valid() {
		return false
	}
	key := intakeBaseKey(r.checkpoint, p.Owner, p.Before.Base)
	if ref.Key == key {
		return true
	}
	suffix, ok := strings.CutPrefix(ref.Key, key+"/")
	index, pin, split := strings.Cut(suffix, "-")
	return ok && split && len(index) == 8 && strings.Trim(index, "0123456789") == "" && validRetentionDigest(pin)
}

// Stage records bounded, exact-key drafts before the owner can publish the
// rebase. No draft grants deletion. A mark becomes active only once a verified
// current root covers the replacement and S3 has timestamped the activation.
func (r *IntakeReclaimer) Stage(ctx context.Context, before IntakeCheckpointFrontier, after IntakeCheckpointBase, seal v2part.Digest, groups []IntakeRetiredGroup, links []IntakeRetiredLink, previous *io.SectionReader) error {
	r.sweepMu.Lock()
	defer r.sweepMu.Unlock()
	if r.compact != nil {
		return r.stageCompactProofs(ctx, before, after, seal, groups, links, previous, nil)
	}
	observed, ownerRecord, err := r.observeOwner(ctx)
	if err != nil {
		return err
	}
	plan := intakeDeletePlan{Version: 1, Scope: r.binding, Owner: before.Owner, Epoch: r.lease.CheckpointEpoch(),
		Before: before, After: after, Seal: seal, OwnerRecord: ownerRecord,
		Observed: observed, Grace: intakeRetentionMinimumGrace + r.timeout}
	if err := r.withRoots(ctx, func(_ context.Context, roots IntakeRetentionRoots) error {
		if roots.CatalogThrough < after.Through ||
			after.Catalog != (IntakeCatalogAnchor{}) && roots.Catalog != after.Catalog {
			return errors.New("S3 retention catalog does not cover the rebase")
		}
		plan.Roots = roots.Digest
		return nil
	}); err != nil {
		return err
	}
	if r.draft.After == after && r.draft.Before.Base == before.Base {
		plan = r.draft
	} else {
		r.draft = plan
	}
	plan.Keys = make([]intakeDeleteKey, 0, retentionPlanKeys)
	flush := func() error {
		if len(plan.Keys) == 0 {
			return nil
		}
		if err := r.writePlan(ctx, before.Base, plan); err != nil {
			return err
		}
		plan.Keys = plan.Keys[:0]
		return nil
	}
	add := func(ref intakeDeleteKey) error {
		plan.Keys = append(plan.Keys, ref)
		if len(plan.Keys) == retentionPlanKeys {
			return flush()
		}
		return nil
	}
	first := before.Base.Through + 1
	for _, group := range groups {
		if group.First != first || group.Last < first || group.Last > after.Through || group.Bytes == 0 {
			return errors.New("S3 retirement proof splits or skips a journal group")
		}
		first = group.Last + 1
	}
	if first != after.Through+1 || len(groups) == 0 || len(links) == 0 {
		return errors.New("S3 retirement proof does not cover the rebase")
	}
	prefix := r.scope.journal + "request-"
	if err := r.list(ctx, prefix, fmt.Sprintf("%s%020d", prefix, before.Base.Through),
		func(obj types.Object) (bool, error) {
			group := groups[0]
			key, size := aws.ToString(obj.Key), aws.ToInt64(obj.Size)
			if key != fmt.Sprintf("%s%020d", prefix, group.First) || size <= 0 || uint64(size) != group.Bytes {
				return false, fmt.Errorf("S3 retirement journal proof differs at %q", key)
			}
			groups = groups[1:]
			return len(groups) != 0, add(intakeDeleteKey{Key: key, ETag: aws.ToString(obj.ETag), Bytes: group.Bytes,
				First: group.First, Last: group.Last})
		}); err != nil {
		return err
	}
	if len(groups) != 0 {
		return errors.New("S3 retirement proof is missing covered journal objects")
	}
	for _, link := range links {
		key := intakeCheckpointKey(r.checkpoint, before.Owner, link.Through, link.Digest)
		if link.Compressed {
			key = intakeIncrementKey(r.checkpoint, before.Owner, IntakeCheckpointIncrement{Through: link.Through, Digest: link.Digest})
		}
		if err := r.addRetiredKey(ctx, key, add); err != nil {
			return err
		}
	}
	if before.Base.Valid() {
		key := intakeBaseKey(r.checkpoint, before.Owner, before.Base)
		if err := r.addRetiredKey(ctx, key, add); err != nil {
			return err
		}
		if err := walkIntakeBaseObjects(ctx, key, before.Base, previous,
			func(name string, _ []byte, _ v2part.Digest) error {
				if name == key {
					return nil
				}
				return r.addRetiredKey(ctx, name, add)
			},
		); err != nil {
			return err
		}
	}
	return flush()
}

func (r *IntakeReclaimer) writePlan(ctx context.Context, base IntakeCheckpointBase, plan intakeDeletePlan) error {
	r.sortRetirementKeys(plan)
	key, raw, err := r.encodePlan(plan)
	if err != nil {
		return err
	}
	use := stockReclamation
	if plan.Expiry != nil && plan.Supersedes == "" {
		use = stockPublication
	}
	return r.fenced(ctx, base, func(call context.Context) error {
		if err := r.reservePlan(key, uint64(len(raw)), use); err != nil {
			return err
		}
		return r.putImmutable(call, key, raw, r.planLimit())
	})
}

func (r *IntakeReclaimer) sortRetirementKeys(plan intakeDeletePlan) {
	slices.SortFunc(plan.Keys, func(a, b intakeDeleteKey) int {
		if r.managedExpiry != nil && plan.Expiry.OrphanRoot == "" {
			suffix := "/manifest/" + plan.Expiry.Manifest
			if first, second := strings.HasSuffix(a.Key, suffix), strings.HasSuffix(b.Key, suffix); first != second {
				if first {
					return -1
				}
				return 1
			}
		}
		return strings.Compare(a.Key, b.Key)
	})
}

const compactChildPlanSubdir = "children/"

func (r *IntakeReclaimer) deletePlanName(key string) string {
	name := strings.TrimPrefix(key, r.planPrefix)
	if r.managedExpiry != nil {
		name = strings.TrimPrefix(name, compactChildPlanSubdir)
	}
	return name
}

func (r *IntakeReclaimer) encodePlan(plan intakeDeletePlan) (string, []byte, error) {
	if !r.validPlan(plan) {
		return "", nil, errors.New("invalid S3 proof deletion plan")
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		return "", nil, err
	}
	if int64(len(raw)) > r.planLimit() {
		return "", nil, errors.New("S3 proof deletion plan exceeds size limit")
	}
	prefix := r.planPrefix
	if plan.Expiry != nil && plan.Expiry.Replacement != "" {
		prefix += compactChildPlanSubdir // Older binaries skip this subtree.
	}
	return fmt.Sprintf("%s%x", prefix, sha256.Sum256(raw)), raw, nil
}

// StageCompact records the same recovery cohort as Stage, including exact
// loose closures when a verified archive proof is available.
func (r *IntakeReclaimer) StageCompact(ctx context.Context, before IntakeCheckpointFrontier, after IntakeCheckpointBase,
	seal v2part.Digest, groups []IntakeRetiredGroup, links []IntakeRetiredLink, previous *io.SectionReader, archivePath func(uint64) string,
) error {
	r.sweepMu.Lock()
	defer r.sweepMu.Unlock()
	if r.compact == nil {
		return ErrS3CatalogCoverage
	}
	return r.stageCompactProofs(ctx, before, after, seal, groups, links, previous, archivePath)
}

func (r *IntakeReclaimer) markLimit() int64 {
	if r.compact != nil || r.managedExpiry != nil {
		return compactMarkBytes
	}
	return retentionMarkLimit
}

func (r *IntakeReclaimer) planLimit() int64 {
	if r.expiryCatalog != "" {
		return catalogExpiryPlanLimit
	}
	if r.compact != nil {
		return 4 << 20
	}
	return retentionPlanLimit
}

func (r *IntakeReclaimer) withRoots(ctx context.Context, visit func(context.Context, IntakeRetentionRoots) error) error {
	seen := false
	var visitErr error
	err := r.guard(ctx, func(call context.Context, roots IntakeRetentionRoots) error {
		if seen {
			visitErr = errors.New("repeated external S3 retention roots")
			return visitErr
		}
		seen = true
		if roots.Held == nil || roots.Digest == (v2part.Digest{}) {
			visitErr = errors.New("missing external S3 retention roots")
			return visitErr
		}
		visitErr = visit(call, roots)
		return visitErr
	})
	if !seen && err == nil && visitErr == nil {
		return errors.New("S3 retention guard did not supply roots")
	}
	return errors.Join(err, visitErr)
}

func (r *IntakeReclaimer) CatalogThrough(ctx context.Context) (through uint64, err error) {
	err = r.withRoots(ctx, func(_ context.Context, roots IntakeRetentionRoots) error {
		through = roots.CatalogThrough
		return nil
	})
	return
}

func (r *IntakeReclaimer) ownsPublication(key string) bool {
	return slices.ContainsFunc(r.publicationPrefixes, func(prefix string) bool { return strings.HasPrefix(key, prefix) })
}

func (r *IntakeReclaimer) publicationContext(ctx context.Context) (context.Context, context.CancelFunc, error) {
	l := r.lease
	l.checkpoint.mu.Lock()
	defer l.checkpoint.mu.Unlock()
	if r.closed {
		return nil, nil, ErrIntakeFenced
	}
	if err := l.check(ctx); err != nil {
		return nil, nil, err
	}
	call, cancel := context.WithTimeout(ctx, intakeLeaseSafe-l.elapsed())
	return call, cancel, nil
}

func (r *IntakeReclaimer) addRetiredKey(ctx context.Context, key string, add func(intakeDeleteKey) error) error {
	j := r.lease.journal
	return captureRetentionKey(ctx, j.client, j.bucket, j.timeout, key, add)
}

func captureRetentionKey(ctx context.Context, client *s3.Client, bucket string, timeout time.Duration, key string, add func(intakeDeleteKey) error) error {
	out, err := headRetentionObject(ctx, client, bucket, timeout, key)
	if err != nil {
		return err
	}
	if aws.ToInt64(out.ContentLength) <= 0 || aws.ToString(out.ETag) == "" {
		return fmt.Errorf("S3 retirement object lacks size or ETag: %q", key)
	}
	return add(intakeDeleteKey{Key: key, ETag: *out.ETag, Bytes: uint64(*out.ContentLength)})
}

func (r *IntakeReclaimer) putImmutable(ctx context.Context, key string, raw []byte, limit int64) error {
	if int64(len(raw)) > limit {
		return errors.New("S3 retention metadata exceeds size limit")
	}
	j := r.lease.journal
	if r.compact != nil {
		if err := checkCatalogFence(ctx, j.timeout); err != nil {
			return err
		}
	}
	call, cancel := context.WithTimeout(ctx, j.timeout)
	defer cancel()
	name := strings.TrimPrefix(key, j.base)
	_, err := j.put(call, name, "", raw)
	if err == nil {
		return nil
	}
	actual, _, readErr := r.read(ctx, key, limit)
	if readErr != nil || !bytes.Equal(raw, actual) {
		return errors.Join(err, readErr)
	}
	return nil
}

func (r *IntakeReclaimer) read(ctx context.Context, key string, limit int64) ([]byte, string, error) {
	j := r.lease.journal
	if r.compact != nil {
		if err := checkCatalogFence(ctx, j.timeout); err != nil {
			return nil, "", err
		}
	}
	call, cancel := context.WithTimeout(ctx, j.timeout)
	defer cancel()
	out, err := j.get(call, strings.TrimPrefix(key, j.base))
	if err != nil {
		return nil, "", err
	}
	raw, err := readIntakeObject(out, limit)
	return raw, aws.ToString(out.ETag), err
}

func (r *IntakeReclaimer) head(ctx context.Context, key string) (*s3.HeadObjectOutput, error) {
	j := r.lease.journal
	return headRetentionObject(ctx, j.client, j.bucket, j.timeout, key)
}

func headRetentionObject(ctx context.Context, client *s3.Client, bucket string, timeout time.Duration, key string) (*s3.HeadObjectOutput, error) {
	if err := checkCatalogFence(ctx, timeout); err != nil {
		return nil, err
	}
	call, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	out, err := client.HeadObject(call, &s3.HeadObjectInput{Bucket: &bucket, Key: &key})
	var response *smithyhttp.ResponseError
	if errors.As(err, &response) && response.HTTPStatusCode() == http.StatusNotFound {
		return nil, fs.ErrNotExist
	}
	return out, err
}

func intakeS3Time(response any) (time.Time, error) {
	raw, _ := response.(*smithyhttp.Response)
	if raw == nil {
		return time.Time{}, errors.New("S3 retention response lacks server time")
	}
	return http.ParseTime(raw.Header.Get("Date"))
}

func (r *IntakeReclaimer) observeOwner(ctx context.Context) (time.Time, v2part.Digest, error) {
	l := r.lease
	c := l.checkpoint
	c.mu.Lock()
	defer c.mu.Unlock()
	if r.closed {
		return time.Time{}, v2part.Digest{}, ErrIntakeFenced
	}
	if err := l.check(ctx); err != nil {
		return time.Time{}, v2part.Digest{}, err
	}
	call, cancel := context.WithTimeout(ctx, l.journal.timeout)
	defer cancel()
	out, err := l.journal.get(call, "owner")
	if err != nil {
		return time.Time{}, v2part.Digest{}, err
	}
	body, err := readIntakeObject(out, intakeCheckpointOwnerLimit)
	if err != nil {
		return time.Time{}, v2part.Digest{}, err
	}
	if aws.ToString(out.ETag) != l.etag || !bytes.HasPrefix(body, []byte("active ")) {
		return time.Time{}, v2part.Digest{}, ErrIntakeFenced
	}
	now, err := intakeS3Time(awsmiddleware.GetRawResponse(out.ResultMetadata))
	return now, sha256.Sum256(body), err
}
