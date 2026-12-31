package prompart

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

var errCompactSealPinChanged = errors.New("canonical seal manifest pin changed")

// CompactSealRetirementPlan is a read-only observation of one owner's compact
// frontier. Its object receipts cannot authorize deletion.
type CompactSealRetirementPlan struct {
	Version       int
	Bucket        string
	CatalogPrefix string
	SealPrefix    string
	Owner         string
	Catalog       IntakeCatalogAnchor
	CatalogETag   string
	Recovery      IntakeCatalogAnchor
	HoldETags     map[string]string
	First, Last   uint64
	Covered       []CompactRetirementSeal
	Refused       []CompactRetirementRefusal
	CoveredBytes  uint64
	RefusedBytes  uint64
	EligibleBytes uint64
}

type CompactRetirementSeal struct {
	First, Last uint64
	Manifest    string
	Objects     []CompactRetirementObject
}

type CompactRetirementObject struct {
	Key, ETag string
	Bytes     uint64
}

type CompactRetirementRefusal struct {
	First, Last uint64
	Key         string
	Reason      string
	Detail      string `json:",omitempty"`
}

func (p CompactSealRetirementPlan) Candidates() []CompactRetirementSeal {
	if len(p.Refused) != 0 || p.EligibleBytes == 0 {
		return nil
	}
	return p.Covered
}

// CompactSealRetirementOptions supplies immutable local commit paths and the
// caller's exact external holds. A nil Held set means the external inventory
// is unknown. Previous fixes the expected catalog pin and loose identities
// for a replan. Recovery is an independently verified, durable compact
// recovery anchor. Its zero value protects the loose recovery dependencies.
type CompactSealRetirementOptions struct {
	ArchivePath func(last uint64) string
	SealPath    func(last uint64) string
	Previous    *CompactSealRetirementPlan
	Recovery    IntakeCatalogAnchor
	Held        map[string]struct{}
	HoldCatalog string // Optional second catalog registry on the same seal scope.
}

func (p *CompactSealRetirementPlan) refuse(first, last uint64, key, reason string, cause error) (CompactSealRetirementPlan, error) {
	refusal := CompactRetirementRefusal{First: first, Last: last, Key: key, Reason: reason}
	if cause != nil {
		refusal.Detail = cause.Error()
	}
	p.Refused = append(p.Refused, refusal)
	p.RefusedBytes, p.EligibleBytes = p.CoveredBytes, 0
	return *p, cause
}

// PlanCompactSealRetirement observes the current compact frontier and the
// canonical loose objects named by its verified local archive inputs. The
// checks use uncached reads and never acquire a mutable catalog fence.
func (p *S3BlockPublisher) PlanCompactSealRetirement(ctx context.Context, prefix string, owner v2part.PartID,
	opts CompactSealRetirementOptions,
) (plan CompactSealRetirementPlan, err error) {
	plan = CompactSealRetirementPlan{
		Version: 1, Bucket: p.source.bucket, CatalogPrefix: prefix, SealPrefix: p.prefix,
		Owner: hex.EncodeToString(owner[:]), Recovery: opts.Recovery,
	}
	if !validBlockUploadsPrefix(prefix) || opts.ArchivePath == nil || opts.SealPath == nil ||
		opts.HoldCatalog != "" && !validBlockUploadsPrefix(opts.HoldCatalog) {
		return plan.refuse(0, 0, "", "invalid-scope", ErrS3CatalogCoverage)
	}

	ctx, cancel := context.WithTimeout(ctx, p.limit)
	defer cancel()
	s := p.catalogReadback()
	pointer, etag, _, err := readCatalogPointer(ctx, s, prefix)
	if err != nil {
		return plan.refuse(0, 0, "", "compact-frontier", err)
	}
	root, err := s.readCatalog(ctx, prefix, pointer)
	i, found := root.owner(plan.Owner)
	if err != nil || !root.CompactOnly || root.Seals != p.prefix || !found {
		return plan.refuse(0, 0, pointer.Root, "compact-frontier", errors.Join(ErrS3CatalogCoverage, err))
	}
	catalog := committedCatalog{pointer: pointer, root: root, etag: etag}
	plan.Catalog, plan.CatalogETag = catalog.anchor(prefix, owner), etag

	if prior := opts.Previous; prior != nil &&
		(prior.Version != plan.Version || prior.Bucket != plan.Bucket || prior.Owner != plan.Owner ||
			prior.Catalog != plan.Catalog || prior.CatalogETag != etag) {
		return plan.refuse(1, plan.Catalog.Through, pointer.Root, "catalog-pin-changed", nil)
	}

	registries := []string{prefix}
	if opts.HoldCatalog != "" && opts.HoldCatalog != prefix {
		registries = append(registries, opts.HoldCatalog)
	}
	receipts := make([]catalogStateReceipt, len(registries))
	plan.HoldETags = make(map[string]string, len(registries))
	for i, name := range registries {
		receipt, err := s.readCatalogState(ctx, name)
		if err == nil {
			err = receipt.mutable(p.prefix)
		}
		if err != nil {
			return plan.refuse(1, plan.Catalog.Through, catalogStateKey(name), "unverified-holds", err)
		}
		receipts[i] = receipt
		plan.HoldETags[name] = receipt.etag
	}
	if err := s.verifyUnretiredScope(ctx, prefix, p.prefix, receipts[0].state); err != nil {
		return plan.refuse(1, plan.Catalog.Through, catalogStateKey(prefix), "compact-frontier", err)
	}
	if err := s.verifyCatalogFloor(ctx, prefix, receipts[0].state, root); err != nil {
		return plan.refuse(1, plan.Catalog.Through, catalogStateKey(prefix), "compact-frontier", err)
	}

	var covered []CompactRetirementSeal
	var total uint64
	for _, g := range root.Owners[i].Generations {
		if err := ctx.Err(); err != nil {
			return plan.refuse(g.First, g.Last, g.Manifest, "read-incomplete", err)
		}
		archive, err := localFloatGenerationManifest(opts.ArchivePath(g.Last), owner, g.Last, floatArchiveStream)
		if err != nil || archive.VerifiedArchive == nil || archive.Source.MinOrder != g.First {
			return plan.refuse(g.First, g.Last, g.Manifest, "missing-archive-boundaries", err)
		}
		ends := archive.VerifiedArchive.SealEnds
		pins := archive.VerifiedArchive.SealPins
		if err := verifyCompactArchiveManifest(archive, g); err != nil {
			return plan.refuse(g.First, g.Last, g.Manifest, "archive-pin-changed", err)
		}
		if g.SourceProof != "" {
			proof, err := archive.VerifiedArchive.sourceProof()
			if err != nil || proof != g.SourceProof {
				return plan.refuse(g.First, g.Last, g.Manifest, "archive-pin-changed", errors.Join(ErrS3Corrupt, err))
			}
		}
		blocks, err := s.openCatalogGeneration(ctx, prefix, plan.Owner, g)
		if err := errors.Join(err, closeCatalogBlocks(blocks)); err != nil {
			return plan.refuse(g.First, g.Last, g.Manifest, "incomplete-archive", err)
		}
		first := g.First
		for i, last := range ends {
			var expected v2part.Digest
			if len(pins) != 0 {
				expected = pins[i]
			}
			seal, refused, err := s.observeCompactRetirementSeal(ctx, p.sealKey(owner, last), opts.SealPath(last), owner, first, last, expected)
			if refused != "" {
				reason := "unverified-loose-object"
				if errors.Is(err, errCompactSealPinChanged) {
					reason = "seal-pin-changed"
				}
				return plan.refuse(first, last, refused, reason, err)
			}
			for _, object := range seal.Objects {
				if object.Bytes > math.MaxUint64-total {
					return plan.refuse(first, last, object.Key, "byte-count-overflow", ErrS3Corrupt)
				}
				total += object.Bytes
			}
			covered = append(covered, seal)
			first = last + 1
		}
	}
	plan.First, plan.Last, plan.Covered, plan.CoveredBytes = 1, plan.Catalog.Through, covered, total

	if prior := opts.Previous; prior != nil {
		if key, changed := compactRetirementInventoryChange(prior.Covered, covered); changed {
			return plan.refuse(plan.First, plan.Last, key, "loose-inventory-changed", nil)
		}
	}
	slotPrefix := sealCommitRoot + p.prefix + "/" + plan.Owner + "/"
	if err := s.checkCompactRetirementSlots(ctx, slotPrefix, 0, covered); err != nil {
		return plan.refuse(plan.First, plan.Last, slotPrefix, "loose-frontier", err)
	}
	var refs []intakeDeleteKey
	for _, seal := range covered {
		for _, object := range seal.Objects {
			refs = append(refs, intakeDeleteKey{Key: object.Key, ETag: object.ETag, Bytes: object.Bytes})
		}
	}
	observe := retentionKeyObserver{s.client, s.bucket, s.timeout,
		[]string{slotPrefix, s3PublicationRoot + hex.EncodeToString([]byte(slotPrefix))}}
	lookup := observe.page(ctx, refs)
	for _, seal := range covered {
		for _, object := range seal.Objects {
			current, err := lookup(object.Key)
			if err != nil || aws.ToString(current.ETag) != object.ETag || aws.ToInt64(current.Size) != int64(object.Bytes) {
				return plan.refuse(seal.First, seal.Last, object.Key, "loose-object-changed", err)
			}
		}
	}
	for i, name := range registries {
		current, err := s.readCatalogState(ctx, name)
		if err != nil || current.etag != receipts[i].etag {
			return plan.refuse(plan.First, plan.Last, catalogStateKey(name), "holds-changed", err)
		}
		// Reader leases may have expired between the two observations.
		receipts[i] = current
	}
	if err := s.catalogStillCurrent(ctx, prefix, catalog); err != nil {
		return plan.refuse(plan.First, plan.Last, pointer.Root, "catalog-pin-changed", err)
	}
	if opts.Held == nil {
		plan.refuse(plan.First, plan.Last, "", "unverified-holds", nil)
	} else {
		plan.checkCompactRetirementHolds(receipts, opts.Held)
	}
	if opts.Recovery != plan.Catalog {
		plan.refuse(plan.First, plan.Last, "", "held-recovery-root", nil)
	}
	if len(plan.Refused) == 0 {
		plan.EligibleBytes = total
	}
	return plan, nil
}

func verifyCompactArchiveManifest(archive floatSealManifest, g catalogGeneration) error {
	raw, err := compactCatalogManifest(archive)
	pin, _ := catalogDigest(g.Manifest)
	if err != nil || sha256.Sum256(raw) != pin || archive.Source.MinOrder != g.First {
		return errors.Join(ErrS3Corrupt, err)
	}
	return nil
}

func (s *s3ReadSource) observeCompactRetirementSeal(ctx context.Context, slot, path string, owner v2part.PartID, first, last uint64,
	expected v2part.Digest,
) (CompactRetirementSeal, string, error) {
	root, err := os.OpenRoot(path)
	if err != nil {
		return CompactRetirementSeal{}, slot, err
	}
	defer root.Close()
	raw, err := readInventoryFile(root, floatManifest, maxInventoryBytes)
	if err != nil {
		return CompactRetirementSeal{}, slot, err
	}
	pin := sha256.Sum256(raw)
	if expected != (v2part.Digest{}) && expected != pin {
		return CompactRetirementSeal{}, slot, errCompactSealPinChanged
	}
	refs, refused, err := s.captureCompactRetirementSeal(ctx, slot, raw, owner, first, last, pin)
	if err != nil {
		return CompactRetirementSeal{}, refused, err
	}
	seal := CompactRetirementSeal{First: first, Last: last, Manifest: hex.EncodeToString(pin[:]), Objects: make([]CompactRetirementObject, 0, len(refs))}
	for _, ref := range refs {
		seal.Objects = append(seal.Objects, CompactRetirementObject{Key: ref.Key, ETag: ref.ETag, Bytes: ref.Bytes})
	}
	return seal, "", nil
}

// Capture the original canonical slot and exact immutable children. The
// caller supplies the seal pin from the authenticated archive inputs.
func (s *s3ReadSource) captureCompactRetirementSeal(ctx context.Context, slot string, raw []byte, owner v2part.PartID,
	first, last uint64, pin v2part.Digest,
) ([]intakeDeleteKey, string, error) {
	committed, err := s.readUploadSlot(ctx, slot)
	if err != nil {
		return nil, slot, err
	}
	if committed != pin {
		return nil, slot, errCompactSealPinChanged
	}
	if raw == nil {
		raw, err = s.readPinned(ctx, pin, s3ObjectKey(slot, "manifest", pin), pin, maxInventoryBytes)
		if err != nil {
			return nil, slot, err
		}
	}
	m, err := parseFloatSealManifest(raw, owner, first, last, floatIntakeStream)
	if err != nil {
		return nil, slot, err
	}
	objects, err := s.catalogSealObjects(ctx, slot, pin, raw, m, nil)
	if err != nil {
		return nil, slot, err
	}
	refs := make([]intakeDeleteKey, 0, len(objects))
	for _, key := range slices.Sorted(maps.Keys(objects)) {
		object, checksum, err := s.headCompactRetirementObject(ctx, key, true)
		if err != nil {
			return nil, key, err
		}
		want := objects[key]
		if err := s.verifyCompactRetirementObject(ctx, object, checksum, want); err != nil {
			return nil, key, err
		}
		digest := want.SHA256
		refs = append(refs, intakeDeleteKey{Key: key, ETag: object.ETag, Bytes: object.Bytes,
			First: first, Last: last, SHA256: &digest})
	}
	return refs, "", nil
}

func (s *s3ReadSource) headCompactRetirementObject(ctx context.Context, key string, checksum bool) (CompactRetirementObject, string, error) {
	out, err := s.headCompactObject(ctx, key, checksum)
	if err != nil {
		return CompactRetirementObject{}, "", err
	}
	size, etag := aws.ToInt64(out.ContentLength), aws.ToString(out.ETag)
	if size <= 0 || size == math.MaxInt64 || etag == "" {
		return CompactRetirementObject{}, "", fmt.Errorf("%w: invalid loose object size or ETag for %q", ErrS3Corrupt, key)
	}
	return CompactRetirementObject{Key: key, Bytes: uint64(size), ETag: etag}, aws.ToString(out.ChecksumSHA256), nil
}

func (s *s3ReadSource) headCompactObject(ctx context.Context, key string, checksum bool) (*s3.HeadObjectOutput, error) {
	call, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	input := &s3.HeadObjectInput{Bucket: &s.bucket, Key: &key}
	if checksum {
		input.ChecksumMode = types.ChecksumModeEnabled
	}
	return s.client.HeadObject(call, input)
}

func (s *s3ReadSource) verifyCompactRetirementObject(ctx context.Context, object CompactRetirementObject, checksum string, want blob) error {
	if object.Bytes != want.Bytes {
		return fmt.Errorf("%w: loose object length differs for %q", ErrS3Corrupt, object.Key)
	}
	if checksum != "" {
		if checksum != base64.StdEncoding.EncodeToString(want.SHA256[:]) {
			return fmt.Errorf("%w: loose object checksum differs for %q", ErrS3Corrupt, object.Key)
		}
		return nil
	}
	// Some endpoints omit a checksum on HEAD. Bind the fallback stream to its
	// observed ETag and verify the bytes before recording the receipt.
	call, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	out, err := s.client.GetObject(call, &s3.GetObjectInput{Bucket: &s.bucket, Key: &object.Key, IfMatch: &object.ETag})
	if err != nil {
		return err
	}
	digest := sha256.New()
	n, err := io.Copy(digest, io.LimitReader(out.Body, int64(object.Bytes)+1))
	if err = errors.Join(err, out.Body.Close()); err != nil {
		return err
	}
	if uint64(n) != object.Bytes || aws.ToString(out.ETag) != object.ETag || v2part.Digest(digest.Sum(nil)) != want.SHA256 {
		return fmt.Errorf("%w: loose object bytes or ETag differ for %q", ErrS3Corrupt, object.Key)
	}
	return nil
}

func compactRetirementInventoryChange(old, current []CompactRetirementSeal) (string, bool) {
	if len(old) != len(current) {
		return "", true
	}
	for i, seal := range current {
		past := old[i]
		if past.First != seal.First || past.Last != seal.Last || past.Manifest != seal.Manifest || len(past.Objects) != len(seal.Objects) {
			return "", true
		}
		for j, object := range seal.Objects {
			if past.Objects[j] != object {
				return object.Key, true
			}
		}
	}
	return "", false
}

// Only the authenticated manifests add candidates. The slot list detects
// unexpected or missing commits within the exact covered prefix.
func (s *s3ReadSource) checkCompactRetirementSlots(ctx context.Context, prefix string, after uint64, seals []CompactRetirementSeal) error {
	if len(seals) == 0 {
		return ErrS3CatalogCoverage
	}
	var next int
	err := s.walkCompactRetirementSlots(ctx, prefix, after, seals[len(seals)-1].Last, func(key string, ordinal uint64) error {
		if next >= len(seals) || ordinal != seals[next].Last {
			return fmt.Errorf("%w: unexpected loose seal slot %q", ErrS3CatalogCoverage, key)
		}
		next++
		return nil
	})
	if err != nil {
		return err
	}
	if next != len(seals) {
		return ErrS3CatalogCoverage
	}
	return nil
}

func (s *s3ReadSource) walkCompactRetirementSlots(ctx context.Context, prefix string, after, through uint64,
	visit func(string, uint64) error,
) error {
	last := prefix + sealSequence(through)
	input := &s3.ListObjectsV2Input{Bucket: &s.bucket, Prefix: &prefix}
	if after != 0 {
		input.StartAfter = aws.String(prefix + sealSequence(after))
	}
	end := errors.New("end of compact coverage")
	err := s.listCatalogPages(ctx, input, false, func(page *s3.ListObjectsV2Output) error {
		for _, object := range page.Contents {
			key := aws.ToString(object.Key)
			if key > last {
				return end
			}
			ordinal := retentionOrdinal(key, prefix)
			if ordinal <= after {
				return ErrS3CatalogCoverage
			}
			if err := visit(key, ordinal); err != nil {
				return err
			}
		}
		return nil
	})
	if errors.Is(err, end) {
		return nil
	}
	return err
}

func (p *CompactSealRetirementPlan) checkCompactRetirementHolds(receipts []catalogStateReceipt, external map[string]struct{}) {
	covered := make(map[string]*CompactRetirementSeal)
	for i := range p.Covered {
		seal := &p.Covered[i]
		for _, object := range seal.Objects {
			covered[object.Key] = seal
		}
	}
	check := func(key, reason string) {
		if seal, held := covered[key]; held {
			p.refuse(seal.First, seal.Last, key, reason, nil)
			return
		}
		// A root can keep a seal reachable without naming it directly.
		// Until the planner can resolve that root, protect the whole extent.
		if strings.HasPrefix(key, catalogRoot) && strings.Contains(key, "/root/") ||
			strings.HasPrefix(key, "prom-intake-checkpoint-") ||
			strings.HasPrefix(key, "prom-journal-v1/") && strings.HasSuffix(key, "/owner") {
			p.refuse(p.First, p.Last, key, reason, nil)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(external)) {
		check(key, "held-external-root")
	}
	for _, receipt := range receipts {
		for _, name := range slices.Sorted(maps.Keys(receipt.state.Holds)) {
			hold := receipt.state.Holds[name]
			if !hold.Until.IsZero() && receipt.now.After(hold.Until) {
				continue
			}
			if hold.Kind == CatalogHoldPendingCopy {
				p.refuse(p.First, p.Last, hold.Keys[0], "pending-copy", nil)
				continue
			}
			for _, key := range hold.Keys {
				check(key, "held-"+string(hold.Kind))
			}
		}
	}
}
