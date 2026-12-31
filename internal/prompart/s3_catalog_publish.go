package prompart

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"golang.org/x/sync/errgroup"
)

// ValidateS3CatalogPublication keeps catalog creation an independent
// opt-in on a checkpointed retention stream.
func ValidateS3CatalogPublication(prefix string, mode S3RetentionMode) error {
	if prefix != "" && (!mode.Enabled() || !validBlockUploadsPrefix(prefix)) {
		return errors.New("Prometheus S3 catalog-prefix requires remote retention observe mode or reclaim mode and letters, digits, hyphens or underscores")
	}
	return nil
}

// ValidateCompactCatalogPrefix keeps compact and per-seal publication in
// distinct catalog namespaces.
func ValidateCompactCatalogPrefix(prefix, perSeal string) error {
	if !validBlockUploadsPrefix(prefix) || prefix == perSeal {
		return errors.New("Prometheus compact-catalog-prefix must differ from catalog-prefix and use only letters, digits, hyphens or underscores")
	}
	return nil
}

// CompactCatalogFrontier returns the committed boundary for this owner in
// a compact-only catalog. A new catalog starts at owner genesis.
func (p *S3BlockPublisher) CompactCatalogFrontier(ctx context.Context, prefix string, owner v2part.PartID) (uint64, error) {
	if err := ValidateCompactCatalogPrefix(prefix, ""); err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, p.limit)
	defer cancel()
	catalog, _, err := p.catalogForUpdate(ctx, prefix, true)
	if err != nil {
		return 0, err
	}
	if i, ok := catalog.owner(hex.EncodeToString(owner[:])); ok {
		return catalog.Owners[i].LooseAfter, nil
	}
	return 0, nil
}

// PublishCatalogArchive appends a locally verified compact archive under an
// independent catalog frontier. Replacement of published ranges is disabled.
func (p *S3BlockPublisher) PublishCatalogArchive(ctx context.Context, prefix, dir string, owner v2part.PartID, first, last uint64, replaces v2part.Digest, lease *IntakeJournalLease) error {
	if replaces != (v2part.Digest{}) {
		return errors.New("Prometheus compact catalog supports append only")
	}
	if err := validateCatalogLease(lease, owner, last); err != nil {
		return err
	}
	return p.publishCatalogGeneration(ctx, prefix, dir, owner, first, last, replaces, false, true, lease.CatalogCommitContext)
}

func (p *S3BlockPublisher) publishCatalogGeneration(ctx context.Context, prefix, dir string, owner v2part.PartID, first, last uint64, replaces v2part.Digest, seal, compactOnly bool,
	fence func(context.Context) (context.Context, context.CancelFunc, error),
) error {
	if !validBlockUploadsPrefix(prefix) {
		return errors.New("invalid Prometheus S3 catalog prefix")
	}
	ctx, cancel := context.WithTimeout(ctx, p.limit)
	defer cancel()
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	raw, err := readInventoryFile(root, floatManifest, maxInventoryBytes)
	if err != nil {
		return err
	}
	localPin := sha256.Sum256(raw)
	g := catalogGeneration{First: first, Last: last, Precedence: last, Revision: 1, Seal: seal}
	m, err := parseFloatSealManifest(raw, owner, first, last, g.stream())
	if err != nil {
		return err
	}
	if seal {
		raw, err = catalogSealManifest(m)
		if err != nil {
			return err
		}
	} else if compactOnly {
		if m.VerifiedArchive == nil {
			return errors.New("Prometheus compact catalog requires a verified local archive")
		}
		raw, err = compactCatalogManifest(m)
		if err != nil {
			return err
		}
	}
	pin := sha256.Sum256(raw)
	identity := hex.EncodeToString(owner[:])
	g.Manifest = hex.EncodeToString(pin[:])
	catalog, etag, err := p.catalogForUpdate(ctx, prefix, compactOnly)
	if err != nil {
		return err
	}
	var receipt catalogStateReceipt
	if compactOnly {
		receipt, err = p.catalogReadback().readCatalogState(ctx, prefix)
		if err != nil {
			return err
		}
		if receipt.state.Compact != nil {
			for _, h := range receipt.state.Holds {
				if h.Replacement != nil {
					return ErrS3CatalogCoverage
				}
			}
			if len(catalog.Owners) == 1 && catalog.replacesRoot(hex.EncodeToString(receipt.state.Compact.Base.Catalog.Root[:])) {
				return ErrS3CatalogCoverage
			}
			g.SourceProof, err = m.VerifiedArchive.sourceProof()
			if err != nil {
				return err
			}
		}
	}
	i, found := catalog.owner(identity)
	if !found {
		catalog.Owners = slices.Insert(catalog.Owners, i, catalogOwner{catalogFloor: catalogFloor{Owner: identity}})
	}
	entry := &catalog.Owners[i]
	j, existing := slices.BinarySearchFunc(entry.Generations, first, func(g catalogGeneration, first uint64) int {
		return cmp.Compare(g.First, first)
	})
	if existing && entry.Generations[j].Last == last && entry.Generations[j].Manifest == g.Manifest {
		if receipt.state.Holds[compactPublishHoldPrefix+g.Manifest].Kind == catalogHoldPendingPublish {
			return p.finishCompactPublication(ctx, prefix, identity, entry.Generations[j], nil)
		}
		return nil
	}
	if replaces == (v2part.Digest{}) {
		if first != entry.LooseAfter+1 {
			return fmt.Errorf("append catalog range [%d,%d] after boundary %d", first, last, entry.LooseAfter)
		}
		entry.LooseAfter = last
		entry.Generations = append(entry.Generations, g)
	} else {
		if !existing || entry.Generations[j].Last != last || entry.Generations[j].Manifest != hex.EncodeToString(replaces[:]) {
			return fmt.Errorf("amend catalog range [%d,%d]: previous generation changed", first, last)
		}
		g.Revision = entry.Generations[j].Revision + 1
		g.Recovery = entry.Generations[j].Recovery
		entry.Generations[j] = g
	}
	if err := catalog.validate(); err != nil {
		return err
	}
	shard := catalogShard(prefix, identity, g)
	held := receipt.state.Compact != nil
	if held {
		if err := p.holdCompactPublication(ctx, prefix, shard, pin, catalog, root, m, receipt, nil); err != nil {
			return err
		}
	}
	var tags *compactWriteTags
	if held && p.source.supportsCompactContentETags() {
		tags = &compactWriteTags{}
		ctx = context.WithValue(ctx, compactWriteTagsKey{}, tags)
	}
	var dataClass types.StorageClass
	if compactOnly {
		dataClass = p.compactDataClass
		ctx = context.WithValue(ctx, compactArchiveWriteKey{}, true)
	}
	if err := p.putCatalogParts(ctx, root, shard, m.Parts, dataClass); err != nil {
		return err
	}
	var bounds []catalogTenant
	var verified *verifiedCompactArchive
	if held {
		verified = &verifiedCompactArchive{Bodies: true}
	}
	if compactOnly {
		bounds, err = p.finishLocalCatalogArchive(ctx, root, dir, shard, pin, raw, m, localPin, verified)
	} else {
		bounds, err = p.finishCatalogGeneration(ctx, shard, identity, pin, raw, g)
	}
	if err != nil {
		return err
	}
	if tags != nil {
		tags.attach(shard, verified)
	}
	g.Tenants = bounds
	entry.Generations[j] = g
	if err := p.commitCatalog(ctx, prefix, etag, catalog, fence); err != nil {
		return err
	}
	if held {
		return p.finishCompactPublication(ctx, prefix, identity, g, verified)
	}
	return nil
}

// AmendCatalogSeal replaces the query closure for an exact ordinal range.
// The corrected compact seal must use the same owner and range as the entry.
func (p *S3BlockPublisher) AmendCatalogSeal(ctx context.Context, prefix, dir string, owner v2part.PartID, first, last uint64, replaces v2part.Digest, lease *IntakeJournalLease) error {
	if replaces == (v2part.Digest{}) {
		return errors.New("Prometheus S3 catalog amendment requires a previous digest")
	}
	if err := validateCatalogLease(lease, owner, last); err != nil {
		return err
	}
	return p.publishCatalogGeneration(ctx, prefix, dir, owner, first, last, replaces, true, false, lease.CatalogCommitContext)
}

func (p *S3BlockPublisher) putCatalogParts(ctx context.Context, root *os.Root, shard string, parts []string, dataClass types.StorageClass) error {
	group, work := errgroup.WithContext(ctx)
	group.SetLimit(cap(p.slots))
	for _, name := range parts {
		if work.Err() != nil {
			break
		}
		part, _ := catalogDigest(name)
		group.Go(func() error { return p.putPart(work, root, shard, publicationPart{name: name, pin: part}, dataClass) })
	}
	return group.Wait()
}

func (p *S3BlockPublisher) finishCatalogGeneration(ctx context.Context, shard, owner string, pin v2part.Digest, raw []byte,
	g catalogGeneration,
) ([]catalogTenant, error) {
	if err := p.put(ctx, s3ObjectKey(shard, "manifest", pin), bytes.NewReader(raw), int64(len(raw)), pin); err != nil {
		return nil, err
	}
	// Verify the complete new query closure from its final namespace.
	blocks, err := p.catalogReadback().openFloatPublication(ctx, shard, pin, owner, g.First, g.Last, g.stream())
	if err != nil {
		return nil, err
	}
	return catalogTenants(blocks), closeCatalogBlocks(blocks)
}

// The local verifier opens the exact content-addressed parts acknowledged
// by the store. Only the local verification proof is stripped from the manifest.
func (p *S3BlockPublisher) finishLocalCatalogArchive(ctx context.Context, root *os.Root, dir, shard string, pin v2part.Digest, raw []byte,
	m floatSealManifest, localPin v2part.Digest, verified *verifiedCompactArchive,
) (_ []catalogTenant, err error) {
	canonical, err := compactCatalogManifest(m)
	if err != nil || !bytes.Equal(raw, canonical) || len(m.ArchiveBlocks) != len(m.Parts) {
		return nil, errors.Join(err, ErrS3Corrupt)
	}
	if err := p.put(ctx, s3ObjectKey(shard, "manifest", pin), bytes.NewReader(raw), int64(len(raw)), pin); err != nil {
		return nil, err
	}
	archive, err := openFloatSeal(ctx, dir, "", m.Source.Incarnation, m.Source.MinOrder, m.Source.MaxOrder, false, floatArchiveStream)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, archive.Close()) }()
	if archive.ManifestDigest() != localPin || !archive.ExpiredParts().Empty() {
		return nil, ErrS3Corrupt
	}
	if verified != nil {
		verified.Objects = make([]compactArchiveObject, 1, 1+len(m.Parts)*len(compactArchivePartKinds))
		verified.Objects[0] = compactArchiveObject{Pin: pin, Size: int64(len(raw))}
	}
	for i, block := range archive.blocks {
		d := block.parts[0].desc
		if d.Version != compactSourceVersion || d.Group != intakeGroup || d.FrameTable != nil || block.archiveBlock == nil {
			return nil, ErrS3Corrupt
		}
		if verified != nil {
			name := m.Parts[i]
			info, err := root.Stat(filepath.Join(name, descriptorName))
			if err != nil {
				return nil, err
			}
			verified.Objects = append(verified.Objects, compactArchiveObject{Pin: mustCatalogPin(name), Size: info.Size()})
			for _, ref := range d.Files[:2] {
				verified.Objects = append(verified.Objects, compactArchiveObject{Pin: ref.SHA256, Size: int64(ref.Bytes)})
			}
		}
	}
	return catalogTenants(archive.blocks), nil
}

func (p *S3BlockPublisher) catalogReadback() *s3ReadSource {
	s := p.source
	return &s3ReadSource{client: s.client, bucket: s.bucket, slots: s.slots, timeout: s.timeout, metrics: s.metrics}
}

func (p *S3BlockPublisher) commitCatalog(ctx context.Context, prefix, etag string, catalog queryCatalog,
	fence func(context.Context) (context.Context, context.CancelFunc, error),
) error {
	s := p.catalogReadback()
	receipt, err := s.readCatalogState(ctx, prefix)
	if err != nil {
		return err
	}
	if err := s.verifyUnretiredScope(ctx, prefix, p.prefix, receipt.state); err != nil {
		return err
	}
	if receipt.state.Compact != nil {
		if err := s.verifyManagedCompactRoot(ctx, prefix, receipt.state, catalog, true); err != nil {
			return err
		}
	}
	if err := s.verifyCatalogFloor(ctx, prefix, receipt.state, catalog); err != nil {
		return err
	}
	return s.withCatalogFence(ctx, prefix, p.prefix, receipt, func(call context.Context, _ *catalogFence) error {
		_, err := p.publishCatalogRoot(call, prefix, etag, catalog, fence)
		return err
	})
}

// Keep root creation within the same fence as the pointer CAS so an orphan
// collector cannot remove a root between verification and publication.
func (p *S3BlockPublisher) publishCatalogRoot(ctx context.Context, prefix, etag string, catalog queryCatalog,
	fence func(context.Context) (context.Context, context.CancelFunc, error),
) (catalogPointer, error) {
	catalogRaw, catalogPin, err := catalogRootBytes(catalog)
	if err != nil {
		return catalogPointer{}, err
	}
	catalogRef := hex.EncodeToString(catalogPin[:])
	rootKey := catalogRoot + prefix + "/root/" + catalogRef
	if err := checkCatalogFence(ctx, 0); err != nil {
		return catalogPointer{}, err
	}
	if err := p.put(ctx, rootKey, bytes.NewReader(catalogRaw), int64(len(catalogRaw)), catalogPin); err != nil {
		return catalogPointer{}, err
	}
	if recording, _ := ctx.Value(compactArchiveWriteKey{}).(bool); !recording && !p.writerChecksums {
		if _, err := p.catalogReadback().readPinned(ctx, catalogPin, rootKey, catalogPin, maxInventoryBytes); err != nil {
			return catalogPointer{}, err
		}
	}
	pointer := catalogPointer{Root: catalogRef, Floors: catalog.floors()}
	raw, err := json.Marshal(pointer)
	if err != nil {
		return catalogPointer{}, err
	}
	return pointer, p.advanceCatalog(ctx, prefix, etag, raw, fence)
}

// PublishCatalogSeals advances through a bounded batch of checkpointed
// compact seals. Their query layout retains the original label windows,
// chunk boundaries and precedence, including across an archive boundary.
func (p *S3BlockPublisher) PublishCatalogSeals(ctx context.Context, prefix string, owner v2part.PartID, target uint64, lease *IntakeJournalLease) (uint64, error) {
	if !validBlockUploadsPrefix(prefix) {
		return 0, errors.New("invalid Prometheus S3 catalog prefix")
	}
	if err := validateCatalogLease(lease, owner, target); err != nil {
		return 0, err
	}
	return p.publishCatalogSeals(ctx, prefix, owner, target, lease.CatalogCommitContext)
}

func validateCatalogLease(lease *IntakeJournalLease, owner v2part.PartID, through uint64) error {
	if lease != nil {
		frontier := lease.CheckpointFrontier()
		if frontier.Owner == owner && frontier.Checkpoint >= through {
			return nil
		}
	}
	return errors.New("Prometheus S3 catalog publication requires checkpointed coverage from the intake owner lease")
}

func (p *S3BlockPublisher) publishCatalogSeals(ctx context.Context, prefix string, owner v2part.PartID, target uint64,
	fence func(context.Context) (context.Context, context.CancelFunc, error),
) (uint64, error) {
	ctx, cancel := context.WithTimeout(ctx, p.limit)
	defer cancel()
	catalog, etag, err := p.catalogForUpdate(ctx, prefix, false)
	if err != nil {
		return 0, err
	}
	identity := hex.EncodeToString(owner[:])
	i, found := catalog.owner(identity)
	if !found {
		catalog.Owners = slices.Insert(catalog.Owners, i, catalogOwner{catalogFloor: catalogFloor{Owner: identity}})
	}
	entry := &catalog.Owners[i]
	committed := entry.LooseAfter
	if committed >= target {
		return committed, nil
	}
	slotPrefix := sealCommitRoot + p.prefix + "/" + identity + "/"
	keys, err := p.source.listSealTail(ctx, slotPrefix, committed, catalogSealBatch)
	if err != nil {
		return committed, err
	}
	staged := make([]stagedCatalogSeal, 0, min(len(keys), catalogSealBatch))
	through := committed
	for _, key := range keys[:min(len(keys), catalogSealBatch)] {
		last, _ := strconv.ParseUint(strings.TrimPrefix(key, slotPrefix), 10, 64)
		if last > target {
			break
		}
		seal, err := p.copyCatalogSeal(ctx, prefix, owner, key, through+1, last)
		if err != nil {
			return committed, err
		}
		staged = append(staged, seal)
		through = last
	}
	if through == committed {
		return committed, fmt.Errorf("%w: no sealed catalog input through %d", ErrS3Incomplete, target)
	}
	for _, seal := range staged {
		g := seal.generation
		g.Tenants, err = p.finishCatalogGeneration(ctx, seal.shard, identity, seal.pin, seal.raw, g)
		if err != nil {
			return committed, err
		}
		entry.Generations = append(entry.Generations, g)
	}
	entry.LooseAfter = through
	if err := p.commitCatalog(ctx, prefix, etag, catalog, fence); err != nil {
		return committed, err
	}
	return entry.LooseAfter, nil
}

const catalogSealBatch = 8

type stagedCatalogSeal struct {
	generation catalogGeneration
	raw        []byte
	shard      string
	pin        v2part.Digest
}

func (p *S3BlockPublisher) copyCatalogSeal(ctx context.Context, prefix string, owner v2part.PartID, source string, first, last uint64) (stagedCatalogSeal, error) {
	pin, err := p.source.readUploadSlot(ctx, source)
	if err != nil {
		return stagedCatalogSeal{}, err
	}
	raw, err := p.source.readPinned(ctx, pin, s3ObjectKey(source, "manifest", pin), pin, maxInventoryBytes)
	if err != nil {
		return stagedCatalogSeal{}, err
	}
	m, err := parseFloatSealManifest(raw, owner, first, last, floatIntakeStream)
	if err != nil {
		return stagedCatalogSeal{}, err
	}
	queryRaw, err := catalogSealManifest(m)
	if err != nil {
		return stagedCatalogSeal{}, err
	}
	queryPin := sha256.Sum256(queryRaw)
	g := catalogGeneration{First: first, Last: last, Precedence: last, Revision: 1, Manifest: hex.EncodeToString(queryPin[:]), Seal: true}
	identity := hex.EncodeToString(owner[:])
	shard := catalogShard(prefix, identity, g)
	group, work := errgroup.WithContext(ctx)
	group.SetLimit(cap(p.slots))
	for _, name := range m.Parts {
		if work.Err() != nil {
			break
		}
		part, _ := catalogDigest(name)
		group.Go(func() error { return p.copyCatalogPart(work, source, shard, pin, part) })
	}
	if err := group.Wait(); err != nil {
		return stagedCatalogSeal{}, err
	}
	if p.reclaim != nil && p.reclaim.sealCatalog == prefix {
		g.Recovery, err = p.captureCatalogSeal(ctx, prefix, identity, g, source, pin, raw, m)
		if err != nil {
			return stagedCatalogSeal{}, err
		}
	}
	return stagedCatalogSeal{generation: g, shard: shard, pin: queryPin, raw: queryRaw}, nil
}

func catalogSealManifest(m floatSealManifest) ([]byte, error) {
	// Preserve index bounds and remove references to intake-only state.
	m.Membership, m.Late, m.LateObjects = nil, nil, nil
	raw, err := json.Marshal(m)
	return append(raw, '\n'), err
}

func (p *S3BlockPublisher) copyCatalogPart(ctx context.Context, source, shard string, pin, part v2part.Digest) error {
	raw, err := p.source.readPinned(ctx, pin, s3ObjectKey(source, "descriptor", part), part, maxDescriptorBytes)
	if err != nil {
		return err
	}
	d, err := parsePartDescriptor(raw)
	if err != nil {
		return err
	}
	for i, kind := range [...]string{"data", "index"} {
		digest := d.Files[i].SHA256
		sourceKey := s3ObjectKey(source, kind, digest)
		key := s3ObjectKey(shard, kind, digest)
		if err := p.copyCatalogObject(ctx, sourceKey, key); err != nil {
			return err
		}
	}
	return p.put(ctx, s3ObjectKey(shard, "descriptor", part), bytes.NewReader(raw), int64(len(raw)), part)
}

func (p *S3BlockPublisher) copyCatalogObject(ctx context.Context, sourceKey, key string) error {
	_, err := p.copyCatalogObjectTo(ctx, p.source, sourceKey, key, "")
	if err != nil && !uploadConflict(err) {
		return fmt.Errorf("copy catalog object %q: %w", key, err)
	}
	return nil
}

func (p *S3BlockPublisher) copyCatalogObjectTo(ctx context.Context, destination *s3ReadSource, sourceKey, key string, class types.StorageClass) (*s3.CopyObjectOutput, error) {
	call, cancel := context.WithTimeout(ctx, destination.timeout)
	defer cancel()
	select {
	case p.slots <- struct{}{}:
	case <-call.Done():
		return nil, call.Err()
	}
	defer func() { <-p.slots }()
	return destination.client.CopyObject(call, catalogCopyInput(p.source.bucket, destination.bucket, sourceKey, key, class))
}

func catalogCopyInput(sourceBucket, destinationBucket, sourceKey, key string, class types.StorageClass) *s3.CopyObjectInput {
	return &s3.CopyObjectInput{
		Bucket: aws.String(destinationBucket), Key: aws.String(key), IfNoneMatch: aws.String("*"),
		CopySource:        aws.String(url.PathEscape(sourceBucket + "/" + sourceKey)),
		ChecksumAlgorithm: types.ChecksumAlgorithmSha256,
		StorageClass:      class,
	}
}

func (p *S3BlockPublisher) catalogForUpdate(ctx context.Context, prefix string, compactOnly bool) (queryCatalog, string, error) {
	pointer, etag, _, err := readCatalogPointer(ctx, p.source, prefix)
	if errors.Is(err, ErrS3Incomplete) {
		return queryCatalog{Seals: p.prefix, CompactOnly: compactOnly}, "", nil
	}
	if err != nil {
		return queryCatalog{}, "", err
	}
	catalog, err := p.source.readCatalog(ctx, prefix, pointer)
	if err == nil && (catalog.Seals != p.prefix || catalog.CompactOnly != compactOnly) {
		err = fmt.Errorf("%w: catalog %q has a different seal prefix or publication mode", ErrS3Corrupt, prefix)
	}
	return catalog, etag, err
}

func (p *S3BlockPublisher) advanceCatalog(ctx context.Context, prefix, etag string, raw []byte,
	fence func(context.Context) (context.Context, context.CancelFunc, error),
) error {
	call, cancel := context.WithTimeout(ctx, p.source.timeout)
	defer cancel()
	select {
	case p.slots <- struct{}{}:
	case <-call.Done():
		return call.Err()
	}
	defer func() { <-p.slots }()
	if fence != nil {
		fenced, release, err := fence(call)
		if err != nil {
			return err
		}
		defer release()
		call = fenced
	}
	digest := sha256.Sum256(raw)
	key := catalogRoot + prefix + "/current"
	input := &s3.PutObjectInput{
		Bucket: aws.String(p.source.bucket), Key: aws.String(key), Body: bytes.NewReader(raw),
		ContentLength: aws.Int64(int64(len(raw))), ChecksumSHA256: aws.String(base64.StdEncoding.EncodeToString(digest[:])),
	}
	if etag == "" {
		input.IfNoneMatch = aws.String("*")
	} else {
		input.IfMatch = aws.String(etag)
	}
	if err := checkCatalogFence(call, 0); err != nil {
		return err
	}
	_, putErr := p.source.client.PutObject(call, input)
	// A lost response can mean this exact CAS committed. Verify the stored
	// pointer independently of the attempt's request deadline.
	_, _, observed, err := readCatalogPointer(ctx, p.source, prefix)
	if err == nil && bytes.Equal(observed, raw) {
		return nil
	}
	return errors.Join(fmt.Errorf("catalog pointer %q did not retain the proposed root", key), putErr, err)
}
