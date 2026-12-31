package prompart

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

const compactProofLimit = 64

// The registry ties proof authority to one physical scope and stable owner.
// A catalog document is a query commit. Only the exact owner CAS can commit
// Pending. The oldest cohort releases proof stock first.
type compactProofRegistry struct {
	Version       int
	Binding       v2part.Digest
	Owner         v2part.PartID
	Journal       string
	Checkpoint    string
	ReadOnly      bool `json:",omitempty"`
	Ready         bool
	Grace         time.Duration
	Base          IntakeCheckpointBase
	SealedThrough uint64                     `json:",omitempty"` // Known sealed tail, advanced only with the base CAS.
	Pending       string                     `json:",omitempty"`
	Abandon       bool                       `json:",omitempty"`
	Committed     []compactProofProgress     `json:",omitempty"`
	ClosedThrough uint64                     `json:",omitempty"`
	Complete      uint64                     `json:",omitempty"`
	HoldSerial    uint64                     `json:",omitempty"`
	LooseClosed   uint64                     `json:",omitempty"` // Reject new references at or below this ordinal.
	LooseComplete uint64                     `json:",omitempty"` // Verified absence through this contiguous ordinal.
	Expiry        *compactExpiryBatch        `json:",omitempty"`
	Mirror        *CompactCatalogCopyReceipt `json:",omitempty"`
}

type compactProofProgress struct {
	Cohort      string
	Predecessor IntakeCheckpointBase
	Next        int // Plan completion is durable before metadata removal.
	Cleaned     int
	Committed   time.Time
	Plan        string `json:",omitempty"` // A replacement mark plan for the current child.
	Obsolete    string `json:",omitempty"` // The superseded plan awaiting metadata cleanup.
	Closed      bool   `json:",omitempty"`
	ProofDone   bool   `json:",omitempty"`
	Done        bool   `json:",omitempty"`
}

func (s compactProofRegistry) valid(floor catalogPointer) bool {
	if s.Version != 1 || s.Binding == (v2part.Digest{}) || s.Owner == (v2part.PartID{}) ||
		!validBlockUploadsPrefix(s.Journal) || !validBlockUploadsPrefix(s.Checkpoint) ||
		floor.Root == "" || s.Grace < intakeRetentionMinimumGrace ||
		s.Base != (IntakeCheckpointBase{}) && (!s.Base.Valid() || !s.Base.Compact && (s.Base.FirstLoose != 0 || s.Base.Catalog != (IntakeCatalogAnchor{}))) ||
		s.Pending != "" && !validRetentionDigest(s.Pending) || s.Abandon && s.Pending == "" ||
		len(s.Committed)+btoi(s.Pending != "") > compactProofLimit ||
		s.Complete > s.ClosedThrough || s.ClosedThrough > s.Base.Through || s.SealedThrough < s.Base.Through ||
		s.LooseComplete > s.LooseClosed || s.LooseClosed > s.Base.Catalog.Through || s.Mirror != nil && !s.Mirror.valid() || s.Expiry != nil && !s.Expiry.valid() {
		return false
	}
	if s.ReadOnly && (s.SealedThrough != 0 || s.Base != (IntakeCheckpointBase{}) || s.Pending != "" || len(s.Committed) != 0 || s.Mirror != nil || s.Expiry != nil) {
		return false
	}
	seen := map[string]bool{s.Pending: true}
	for _, entry := range s.Committed {
		if !validRetentionDigest(entry.Cohort) || seen[entry.Cohort] ||
			entry.Predecessor != (IntakeCheckpointBase{}) && !entry.Predecessor.Valid() ||
			entry.Predecessor.Through > s.Base.Through || entry.Next > 0 && !entry.Closed ||
			entry.Next < 0 || entry.Next > compactProofLimit || entry.Cleaned < 0 ||
			entry.Cleaned > entry.Next || entry.Next-entry.Cleaned > 1 || entry.Committed.IsZero() ||
			entry.Plan != "" && !validRetentionDigest(entry.Plan) ||
			entry.Obsolete != "" && (entry.Plan == "" || !validRetentionDigest(entry.Obsolete) || entry.Obsolete == entry.Plan) ||
			entry.Done && (entry.Next != entry.Cleaned || entry.Plan != "" || entry.Obsolete != "") {
			return false
		}
		seen[entry.Cohort] = true
	}
	return true
}

func btoi(value bool) int {
	if value {
		return 1
	}
	return 0
}

func (s compactProofRegistry) closedProofKey(key string) bool {
	if s.ClosedThrough == 0 {
		return false
	}
	scope := newS3RetentionScope(&s3RetentionProof{owner: s.Owner, journalBase: "prom-journal-v1/" + s.Journal + "/",
		checkpoint: s.Checkpoint})
	kind, ordinal := scope.classify(key)
	if kind == retentionJournal || kind == retentionCheckpoint {
		return ordinal <= s.ClosedThrough
	}
	prefix := fmt.Sprintf("prom-intake-checkpoint-base-v1/%s/%x/", s.Checkpoint, s.Owner)
	if suffix, exists := strings.CutPrefix(key, prefix); exists {
		sequence, _, _ := strings.Cut(suffix, "/")
		ordinal := retentionOrdinal(prefix+sequence, prefix)
		current := intakeBaseKey(s.Checkpoint, s.Owner, s.Base)
		inside := func(baseKey string) bool { return key == baseKey || strings.HasPrefix(key, baseKey+"/") }
		if ordinal == 0 || ordinal > s.ClosedThrough || inside(current) {
			return false
		}
		// A second base at the same ordinal has its own closure. An
		// earlier cohort at that ordinal cannot close its predecessor.
		for _, progress := range s.Committed {
			if !progress.Closed && progress.Predecessor.Through == ordinal &&
				inside(intakeBaseKey(s.Checkpoint, s.Owner, progress.Predecessor)) {
				return false
			}
		}
		return true
	}
	return false
}

func (s *s3ReadSource) verifyManagedCompactRoot(ctx context.Context, prefix string, state managedCatalogState, root queryCatalog, hybrid bool) error {
	_, err := s.managedCompactFloor(ctx, prefix, state, root, hybrid)
	return err
}

func (s *s3ReadSource) managedCompactFloor(ctx context.Context, prefix string, state managedCatalogState, root queryCatalog, hybrid bool) (queryCatalog, error) {
	if err := s.verifyManagedCompactMarker(ctx, prefix, state, root, hybrid); err != nil {
		return queryCatalog{}, err
	}
	return s.catalogRetentionFloor(ctx, prefix, state, root)
}

func (s *s3ReadSource) verifyManagedCompactMarker(ctx context.Context, prefix string, state managedCatalogState, root queryCatalog, hybrid bool) error {
	proof := state.Compact
	if proof == nil || !proof.Ready || !root.CompactOnly || len(root.Owners) != 1 ||
		root.Owners[0].Owner != hex.EncodeToString(proof.Owner[:]) || root.Seals != state.Seals ||
		hybrid && proof.ReadOnly {
		return ErrS3CatalogCoverage
	}
	if err := s.readCatalogRetiredMarker(ctx, prefix, root.Seals); err != nil {
		return errors.Join(ErrS3CatalogCoverage, err)
	}
	return nil
}

// CheckCompactEnrollment is also called when sweeping is paused. The
// permanent marker makes a missing registry a refusal on the owner route.
func (p *S3BlockPublisher) CheckCompactEnrollment(ctx context.Context, prefix string, owner v2part.PartID, required bool) (bool, error) {
	s := p.catalogReadback()
	receipt, err := s.readCatalogState(ctx, prefix)
	if err != nil {
		return false, err
	}
	if receipt.state.Compact == nil {
		if required {
			return false, ErrS3CatalogCoverage
		}
		// A marker requires its own live registry. A different marker
		// means this compact writer would overlap a managed stream.
		marker, err := s.compactCoverageMarker(ctx, p.prefix)
		if err != nil {
			return false, err
		}
		if marker != "" {
			return false, ErrS3CatalogCoverage
		}
		return false, nil
	}
	if receipt.state.Compact.Owner != owner || receipt.state.Compact.ReadOnly {
		return false, ErrS3CatalogCoverage
	}
	c, err := s.committedCatalogMode(ctx, prefix, p.prefix, true)
	if err != nil {
		return false, err
	}
	return true, s.verifyManagedCompactRoot(ctx, prefix, receipt.state, c.root, true)
}

func (s *s3ReadSource) compactCoverageMarker(ctx context.Context, seals string) (string, error) {
	key := sealCommitRoot + seals + "/" + catalogRetiredMarker
	body, err := s.get(ctx, key, 0, 0, 0)
	if errors.Is(err, ErrS3Incomplete) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	raw, err := io.ReadAll(io.LimitReader(body, 161))
	if err := closeS3Body(body, err); err != nil {
		return "", err
	}
	if !validBlockUploadsPrefix(string(raw)) {
		return "", ErrS3CatalogCoverage
	}
	return string(raw), nil
}

type compactProofReclaimer struct {
	publisher                *S3BlockPublisher
	prefix                   string
	cohortBase               string
	binding                  v2part.Digest
	destination              *s3ReadSource
	copyPrefix               string
	finalMirror              bool
	primaryClosure           compactClosureCache
	mirrorClosure            compactClosureCache
	orphanCohort, orphanPlan string // Bounded metadata scans, protected by sweepMu.
	primingCohort            string
	primingChild             int
}

type compactProofRoots struct {
	finalMirror     bool
	fence           *catalogFence
	catalog         committedCatalog
	receipt         catalogStateReceipt
	destinationRoot string
	destination     committedCatalog
	mirror          catalogStateReceipt
	active          map[string]struct{} // Active leases and unbounded holds.
}

// UseFinalCompactMirror enables the managed cascade's copy and retirement
// ordering. Call before starting catalog or retention workers.
func (r *IntakeReclaimer) UseFinalCompactMirror() {
	r.compact.finalMirror = true
}

// ValidateCompactReclaimMirror checks the catalog-only destination used for
// the owner's conditional copies.
func ValidateCompactReclaimMirror(primary, mirror S3ReadConfig) error {
	if mirror.Bucket == primary.Bucket || mirror.BlockUploadsPrefix != "" || len(mirror.Manifests) != 0 ||
		mirror.CachePath != "" || mirror.CacheBytes != 0 {
		return errors.New("compact reclamation requires an independent catalog-only bucket")
	}
	if mirror.Client.Endpoint != primary.Client.Endpoint {
		return errors.New("compact mirror and primary must use the same S3 service for conditional CopyObject")
	}
	return mirror.Validate(ReaderOptions{})
}

// OpenCompactIntakeReclaim attaches to a previously enrolled primary and
// mirror. Opening a production owner cannot enroll a new scope.
func (l *IntakeJournalLease) OpenCompactIntakeReclaim(ctx context.Context, p *S3BlockPublisher, prefix, checkpoint string,
	scope v2part.Digest, budget IntakeStockBudget, destination S3ReadConfig, receiptDir string,
) (*IntakeReclaimer, error) {
	return l.openCompactIntakeReclaim(ctx, p, prefix, checkpoint, scope, budget, &destination, receiptDir, true)
}

// EnableCompactIntakeReclaim also permits initial enrollment for fixtures.
func (l *IntakeJournalLease) EnableCompactIntakeReclaim(ctx context.Context, p *S3BlockPublisher, prefix, checkpoint string,
	scope v2part.Digest, budget IntakeStockBudget, destination *S3ReadConfig,
) (*IntakeReclaimer, error) {
	return l.openCompactIntakeReclaim(ctx, p, prefix, checkpoint, scope, budget, destination, "", false)
}

func (l *IntakeJournalLease) openCompactIntakeReclaim(ctx context.Context, p *S3BlockPublisher, prefix, checkpoint string,
	scope v2part.Digest, budget IntakeStockBudget, destination *S3ReadConfig, receiptDir string, enrolledOnly bool,
) (*IntakeReclaimer, error) {
	if l.checkpoint == nil || p == nil || !validBlockUploadsPrefix(prefix) || l.journal.bucket != p.source.bucket {
		return nil, errors.New("invalid compact proof reclamation scope")
	}
	owner := l.CheckpointFrontier().Owner
	journal := strings.TrimSuffix(strings.TrimPrefix(l.journal.base, "prom-journal-v1/"), "/")
	j, b := l.journal.client.Options(), p.source.client.Options()
	if j.Region != b.Region || aws.ToString(j.BaseEndpoint) != aws.ToString(b.BaseEndpoint) || j.UsePathStyle != b.UsePathStyle {
		return nil, errors.New("compact proof reclamation requires journal and catalog in the same bucket scope")
	}
	identity := []string{fmt.Sprintf("%x", scope), fmt.Sprintf("%x", owner), b.Region, aws.ToString(b.BaseEndpoint),
		p.source.bucket, fmt.Sprint(b.UsePathStyle), journal, checkpoint, p.prefix, prefix}
	mode := &compactProofReclaimer{publisher: p, prefix: prefix,
		cohortBase: fmt.Sprintf("%sretention-v1/%x/cohort/", l.journal.base, owner)}
	timeout := max(l.journal.timeout, p.source.timeout)
	if destination != nil {
		d := *destination
		if d.BlockUploadsPrefix != "" || len(d.Manifests) != 0 || d.Bucket == p.source.bucket ||
			!validBlockUploadsPrefix(d.CatalogPrefix) {
			return nil, errors.New("compact proof reclamation requires an independent catalog-only destination")
		}
		d.CachePath, d.CacheBytes, d.CacheIntakeSealsOnly = "", 0, false
		var err error
		mode.destination, err = newS3ReadSource(d, &Reader{}, ReaderOptions{})
		if err != nil {
			return nil, err
		}
		mode.copyPrefix = d.CatalogPrefix
		identity = append(identity, d.Client.Region, d.Client.Endpoint, d.Bucket, fmt.Sprint(d.Client.PathStyle), d.CatalogPrefix)
		timeout = max(timeout, mode.destination.timeout)
	}
	raw, err := json.Marshal(identity)
	if err != nil {
		return nil, err
	}
	mode.binding = sha256.Sum256(raw)
	if receiptDir != "" {
		mode.primaryClosure.load(filepath.Join(receiptDir, "compact-primary-closure"), mode.binding, false)
		mode.mirrorClosure.load(filepath.Join(receiptDir, "compact-mirror-closure"), mode.binding, true)
	}
	state := compactProofRegistry{Version: 1, Binding: mode.binding, Owner: owner, Journal: journal, Checkpoint: checkpoint,
		Grace: intakeRetentionMinimumGrace + timeout}
	guard := mode.guard(l)
	r, err := l.enableIntakeReclaim(ctx, p, checkpoint, mode.binding, budget, guard, "", mode)
	if err != nil {
		return nil, err
	}
	// The phase I graph is primary-only. A compact-only mirror can lag,
	// but its independent registry and committed closure must be valid.
	if mode.destination != nil {
		mirror := state
		mirror.ReadOnly = true
		if err := mode.enroll(ctx, mode.destination, mode.copyPrefix, mirror, enrolledOnly); err != nil {
			return nil, fmt.Errorf("compact mirror bucket %q: %w", mode.destination.bucket, err)
		}
	}
	frontier := l.CheckpointFrontier()
	state.Base, state.SealedThrough = frontier.Base, frontier.Checkpoint
	source := p.catalogReadback()
	if err := mode.enroll(ctx, source, prefix, state, enrolledOnly); err != nil {
		return nil, fmt.Errorf("compact primary bucket %q: %w", source.bucket, err)
	}
	if enrolledOnly {
		if err := verifyCompactConditionalDelete(ctx, mode.destination, mode.copyPrefix, nil); err != nil {
			return nil, fmt.Errorf("verify conditional delete in compact mirror bucket %q: %w", mode.destination.bucket, err)
		}
		if err := verifyCompactConditionalDelete(ctx, source, prefix, mode.probeConditionalCopy); err != nil {
			return nil, fmt.Errorf("verify compact bucket conditional operations: %w", err)
		}
	}
	return r, nil
}

func verifyCompactBucket(ctx context.Context, s *s3ReadSource) error {
	if err := checkCatalogFence(ctx, s.timeout); err != nil {
		return err
	}
	call, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	out, err := s.client.GetBucketVersioning(call, &s3.GetBucketVersioningInput{Bucket: &s.bucket})
	if err != nil {
		return err
	}
	if out.Status != "" || out.MFADelete != "" {
		return errors.New("compact proof reclamation requires a never-versioned bucket")
	}
	return nil
}

func verifyCompactBucketPolicy(ctx context.Context, s *s3ReadSource) error {
	call, cancel := context.WithTimeout(ctx, s.timeout)
	lock, err := s.client.GetObjectLockConfiguration(call, &s3.GetObjectLockConfigurationInput{Bucket: &s.bucket})
	cancel()
	var api smithy.APIError
	if err != nil && (!errors.As(err, &api) || api.ErrorCode() != "ObjectLockConfigurationNotFoundError") ||
		lock != nil && lock.ObjectLockConfiguration != nil {
		return errors.Join(errors.New("compact proof reclamation requires a bucket without Object Lock"), err)
	}
	call, cancel = context.WithTimeout(ctx, s.timeout)
	lifecycle, err := s.client.GetBucketLifecycleConfiguration(call, &s3.GetBucketLifecycleConfigurationInput{Bucket: &s.bucket})
	cancel()
	if err != nil && (!errors.As(err, &api) || api.ErrorCode() != "NoSuchLifecycleConfiguration") || lifecycle != nil && len(lifecycle.Rules) != 0 {
		return errors.Join(errors.New("compact proof reclamation requires a bucket without lifecycle rules"), err)
	}
	return nil
}

// Test both conditional transports on a disposable object outside the proof
// keyspace. A reported precondition failure alone does not prove enforcement.
func verifyCompactConditionalDelete(ctx context.Context, s *s3ReadSource, prefix string,
	probeCopy func(context.Context, string) error,
) error {
	raw := []byte(rand.Text())
	key := catalogRoot + prefix + "/conditional-probe/" + string(raw)
	checksum := sha256.Sum256(raw)
	call, cancel := context.WithTimeout(ctx, s.timeout)
	put, err := s.client.PutObject(call, &s3.PutObjectInput{Bucket: &s.bucket, Key: &key, Body: bytes.NewReader(raw),
		IfNoneMatch: aws.String("*"), ContentLength: aws.Int64(int64(len(raw))), ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(checksum[:]))})
	cancel()
	if err != nil || aws.ToString(put.ETag) == "" {
		return errors.Join(ErrS3CatalogCoverage, err)
	}
	wrong := aws.String(`"conditional-probe-wrong-etag"`)
	call, cancel = context.WithTimeout(ctx, s.timeout)
	_, err = s.client.DeleteObject(call, &s3.DeleteObjectInput{Bucket: &s.bucket, Key: &key, IfMatch: wrong})
	cancel()
	if !compactPreconditionFailed(err) {
		return errors.Join(errors.New("S3 did not reject a wrong single-delete ETag"), err)
	}
	call, cancel = context.WithTimeout(ctx, s.timeout)
	batch, err := s.client.DeleteObjects(call, &s3.DeleteObjectsInput{Bucket: &s.bucket, Delete: &types.Delete{
		Objects: []types.ObjectIdentifier{{Key: &key, ETag: wrong}},
	}})
	cancel()
	if !conditionalBulkUnavailable(err) &&
		(err != nil || len(batch.Errors) != 1 || aws.ToString(batch.Errors[0].Key) != key || aws.ToString(batch.Errors[0].Code) != "PreconditionFailed") {
		return errors.Join(errors.New("S3 did not reject a wrong per-object delete ETag"), err)
	}
	call, cancel = context.WithTimeout(ctx, s.timeout)
	head, err := s.client.HeadObject(call, &s3.HeadObjectInput{Bucket: &s.bucket, Key: &key})
	cancel()
	if err != nil || aws.ToString(head.ETag) != aws.ToString(put.ETag) || aws.ToInt64(head.ContentLength) != int64(len(raw)) {
		return errors.Join(errors.New("S3 conditional-delete probe identity changed"), err)
	}
	var copyErr error
	if probeCopy != nil {
		copyErr = probeCopy(ctx, key)
	}
	call, cancel = context.WithTimeout(ctx, s.timeout)
	_, err = s.client.DeleteObject(call, &s3.DeleteObjectInput{Bucket: &s.bucket, Key: &key, IfMatch: put.ETag})
	cancel()
	if err != nil {
		return errors.Join(copyErr, err)
	}
	call, cancel = context.WithTimeout(ctx, s.timeout)
	_, err = s.client.HeadObject(call, &s3.HeadObjectInput{Bucket: &s.bucket, Key: &key})
	cancel()
	var response *smithyhttp.ResponseError
	if !errors.As(err, &response) || response.HTTPStatusCode() != http.StatusNotFound {
		return errors.Join(copyErr, errors.New("S3 conditional-delete probe did not become absent"), err)
	}
	return copyErr
}

func (m *compactProofReclaimer) enroll(ctx context.Context, s *s3ReadSource, prefix string, wanted compactProofRegistry, enrolledOnly bool) error {
	if err := verifyCompactBucket(ctx, s); err != nil {
		return err
	}
	if err := verifyCompactBucketPolicy(ctx, s); err != nil {
		return err
	}
	receipt, err := s.readCatalogState(ctx, prefix)
	if err != nil {
		return err
	}
	actual := receipt.state.Compact
	if enrolledOnly && (actual == nil || !actual.Ready) {
		return errors.New("managed compact retention requires a ready enrollment")
	}
	seals := m.publisher.prefix
	c, err := s.committedCatalogMode(ctx, prefix, seals, true)
	if err != nil {
		return err
	}
	if len(c.root.Owners) != 1 || c.anchor(prefix, wanted.Owner).Through == 0 {
		return ErrS3CatalogCoverage
	}
	var floor queryCatalog
	if actual != nil {
		if actual.Binding != wanted.Binding || actual.Owner != wanted.Owner || actual.ReadOnly != wanted.ReadOnly ||
			actual.Journal != wanted.Journal || actual.Checkpoint != wanted.Checkpoint {
			return ErrS3CatalogCoverage
		}
		floor, err = s.catalogRetentionFloor(ctx, prefix, receipt.state, c.root)
		if err != nil {
			return err
		}
	}
	if _, err := m.verifyClosure(ctx, c, wanted.Owner, wanted.ReadOnly, nil, floatVerifyBodies, floor); err != nil {
		return err
	}
	if !wanted.ReadOnly && wanted.Base.Compact {
		if err := s.verifyCatalogAnchor(ctx, prefix, c, wanted.Owner, wanted.Base.Catalog); err != nil {
			return err
		}
	}
	if actual != nil {
		if actual.Ready {
			if actual.ReadOnly && !enrolledOnly {
				marker, err := s.compactCoverageMarker(ctx, seals)
				if err != nil {
					return err
				}
				if marker == "" {
					return s.withCatalogFence(ctx, prefix, seals, receipt, func(call context.Context, f *catalogFence) error {
						return m.finishEnrollment(call, c, f)
					})
				}
			}
			return s.verifyManagedCompactMarker(ctx, prefix, receipt.state, c.root, !wanted.ReadOnly)
		}
		if actual.Base != wanted.Base {
			return ErrS3CatalogCoverage
		}
		return s.withCatalogFence(ctx, prefix, seals, receipt, func(call context.Context, f *catalogFence) error {
			return m.finishEnrollment(call, c, f)
		})
	}
	if receipt.state.Floor.Root != "" {
		return ErrS3CatalogCoverage // A per-seal registry cannot be converted.
	}
	if err := s.verifyUnretiredScope(ctx, prefix, seals, receipt.state); err != nil {
		return err
	}
	if !wanted.ReadOnly {
		owners, _, err := s.listSealOwners(ctx, sealCommitRoot+seals+"/")
		if err != nil {
			return err
		}
		if slices.ContainsFunc(owners, func(owner string) bool { return owner != c.root.Owners[0].Owner }) {
			return ErrS3CatalogCoverage
		}
	}
	if err := verifyCompactConditionalDelete(ctx, s, prefix, nil); err != nil {
		return err
	}
	return s.withCatalogFence(ctx, prefix, seals, receipt, func(call context.Context, f *catalogFence) error {
		if err := s.catalogStillCurrent(call, prefix, c); err != nil {
			return err
		}
		state := f.state
		state.Compact, state.Floor = &wanted, c.pointer
		if err := f.update(call, state); err != nil {
			return err
		}
		return m.finishEnrollment(call, c, f)
	})
}

func (m *compactProofReclaimer) finishEnrollment(ctx context.Context, c committedCatalog, fence *catalogFence) error {
	if err := fence.source.catalogStillCurrent(ctx, fence.prefix, c); err != nil {
		return err
	}
	state := fence.state
	proof := *state.Compact
	publisher := m.publisher
	if proof.ReadOnly {
		publisher = &S3BlockPublisher{source: fence.source, prefix: m.publisher.prefix, slots: make(chan struct{}, 1)}
	}
	if err := publisher.verifyCatalogRetiredMarker(ctx, fence.prefix); err != nil {
		return err
	}
	proof.Ready = true
	state.Compact = &proof
	return fence.update(ctx, state)
}

func (m *compactProofReclaimer) guard(l *IntakeJournalLease) IntakeRetentionGuard {
	return func(ctx context.Context, visit func(context.Context, IntakeRetentionRoots) error) error {
		s, prefix, seals := m.publisher.catalogReadback(), m.prefix, m.publisher.prefix
		f := l.CheckpointFrontier()
		c, err := s.committedCatalogMode(ctx, prefix, seals, true)
		if err != nil {
			return err
		}
		receipt, err := s.readCatalogState(ctx, prefix)
		if err != nil {
			return err
		}
		state := receipt.state
		if state.Compact == nil || state.Compact.ReadOnly || state.Compact.Owner != f.Owner || state.Compact.Binding != m.binding {
			return ErrS3CatalogCoverage
		}
		if err := s.verifyManagedCompactRoot(ctx, prefix, state, c.root, true); err != nil {
			return err
		}
		if f.Base.Compact {
			if err := s.verifyCatalogAnchor(ctx, prefix, c, f.Owner, f.Base.Catalog); err != nil {
				return err
			}
		}
		var copied committedCatalog
		var remote catalogStateReceipt
		if m.destination != nil {
			copied, remote, err = m.verifyDestination(ctx, seals, f.Owner, floatVerifyBodies)
			if err != nil {
				return err
			}
		}
		held, active := make(map[string]struct{}), make(map[string]struct{})
		for _, h := range state.Holds {
			if !h.Until.IsZero() && !receipt.now.Before(h.Until) {
				continue
			}
			for _, key := range h.Keys {
				held[key] = struct{}{}
				if h.LeaseUntil == nil || receipt.now.Before(*h.LeaseUntil) {
					active[key] = struct{}{}
				}
			}
		}
		anchor := c.anchor(prefix, f.Owner)
		raw, err := json.Marshal(slices.Sorted(maps.Keys(held)))
		if err != nil {
			return err
		}
		digest := sha256.New()
		digest.Write(anchor.Root[:])
		digest.Write(raw)
		run := func(call context.Context, fence *catalogFence) error {
			if err := s.catalogStillCurrent(call, prefix, c); err != nil {
				return err
			}
			if m.destination != nil {
				if err := m.destination.catalogStillCurrent(call, m.copyPrefix, copied); err != nil {
					return err
				}
			}
			return visit(call, IntakeRetentionRoots{Digest: v2part.Digest(digest.Sum(nil)), Held: held,
				Catalog: anchor, CatalogThrough: anchor.Through,
				compact: &compactProofRoots{finalMirror: m.finalMirror, fence: fence, catalog: c, receipt: receipt,
					destinationRoot: copied.pointer.Root, destination: copied, mirror: remote, active: active}})
		}
		// All compact proof operations use this order. The destination
		// registry protects its read-only graph, never primary proof keys.
		if remote.etag != "" {
			return m.destination.withCatalogFence(ctx, m.copyPrefix, seals, remote, func(call context.Context, _ *catalogFence) error {
				return s.withCatalogFence(call, prefix, seals, receipt, run)
			})
		}
		return s.withCatalogFence(ctx, prefix, seals, receipt, run)
	}
}

func (m *compactProofReclaimer) verifyDestination(ctx context.Context, seals string, owner v2part.PartID, verification floatPublicationVerification) (committedCatalog, catalogStateReceipt, error) {
	c, receipt, floor, err := m.readDestinationCatalog(ctx, seals, owner)
	if err != nil {
		return c, receipt, err
	}
	ctx, err = bindCompactCoverage(ctx, c, receipt, true)
	if err != nil {
		return c, receipt, err
	}
	_, err = m.verifyClosure(ctx, c, owner, true, nil, verification, floor)
	return c, receipt, err
}

func (m *compactProofReclaimer) readDestinationCatalog(ctx context.Context, seals string, owner v2part.PartID) (committedCatalog, catalogStateReceipt, queryCatalog, error) {
	s := m.destination
	if err := verifyCompactBucket(ctx, s); err != nil {
		return committedCatalog{}, catalogStateReceipt{}, queryCatalog{}, err
	}
	c, err := s.committedCatalogMode(ctx, m.copyPrefix, seals, true)
	if err != nil {
		return c, catalogStateReceipt{}, queryCatalog{}, err
	}
	receipt, err := s.readCatalogState(ctx, m.copyPrefix)
	if err != nil {
		return c, receipt, queryCatalog{}, err
	}
	state := receipt.state.Compact
	if state == nil || !state.ReadOnly || state.Owner != owner || state.Binding != m.binding {
		return c, receipt, queryCatalog{}, ErrS3CatalogCoverage
	}
	floor, err := s.managedCompactFloor(ctx, m.copyPrefix, receipt.state, c.root, false)
	return c, receipt, floor, err
}
