package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"golang.org/x/sync/errgroup"
)

// S3BlockUploadConfig enables immutable publication for a writable owner.
type S3BlockUploadConfig struct {
	Read                    S3ReadConfig
	ConcurrentPuts          int
	CatalogPrefix           string
	CompactDataStorageClass types.StorageClass
	// VerifyWriterChecksums is used by the unmanaged compact writer cache.
	VerifyWriterChecksums bool
}

func (c S3BlockUploadConfig) Validate(options ReaderOptions) error {
	if c.Read.BlockUploadsPrefix == "" || len(c.Read.Manifests) != 0 {
		return errors.New("Prometheus S3 publication requires a block-uploads-prefix and no static manifest pins")
	}
	if c.ConcurrentPuts < 0 || c.ConcurrentPuts > maxS3Uploads {
		return fmt.Errorf("Prometheus S3 concurrent-puts must be between 0 and %d", maxS3Uploads)
	}
	if err := ValidateCompactDataStorageClass(c.CompactDataStorageClass); err != nil {
		return err
	}
	return c.Read.Validate(options)
}

// ValidateCompactDataStorageClass allows an archive tier that supports GET without restore.
func ValidateCompactDataStorageClass(class types.StorageClass) error {
	if class != "" && class != types.StorageClassGlacierIr {
		return fmt.Errorf("Prometheus compact-data-storage-class must be empty or %s", types.StorageClassGlacierIr)
	}
	return nil
}

// S3BlockPublisher shares one PUT limit across seals and uploaded blocks.
type S3BlockPublisher struct {
	source           *s3ReadSource
	prefix           string
	slots            chan struct{}
	limit            time.Duration
	reclaim          *IntakeReclaimer
	writerChecksums  bool
	compactDataClass types.StorageClass
}

func OpenS3BlockPublisher(cfg S3BlockUploadConfig, r *Reader, options ReaderOptions) (*S3BlockPublisher, error) {
	if err := cfg.Validate(options); err != nil {
		return nil, err
	}
	source, err := newS3ReadSource(cfg.Read, r, options)
	if err != nil {
		return nil, err
	}
	if source.metrics != nil {
		source.metrics.EnableObject(prommetrics.SealUpload)
	}
	workers := cfg.ConcurrentPuts
	if workers == 0 {
		workers = 4
	}
	return &S3BlockPublisher{source: source, prefix: cfg.Read.BlockUploadsPrefix, slots: make(chan struct{}, workers),
		limit: s3StartupTimeout(cfg.Read), writerChecksums: cfg.VerifyWriterChecksums, compactDataClass: cfg.CompactDataStorageClass}, nil
}

type publicationPart struct {
	name       string
	pin        v2part.Digest
	membership blob
	late       blob
}

func (p *S3BlockPublisher) publishUpload(ctx context.Context, dir string, m importedInventory) error {
	shard := p.uploadKey(m.Tenant, m.Block)
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	raw, err := readInventoryFile(root, manifestName, maxInventoryBytes)
	if err != nil {
		return err
	}
	parts := make([]publicationPart, 0, len(m.Parts))
	for _, entry := range m.Parts {
		pin, err := entry.digest()
		if err != nil {
			return err
		}
		parts = append(parts, publicationPart{name: entry.name(), pin: pin})
	}
	return p.publish(ctx, root, shard, raw, parts, nil)
}

func (p *S3BlockPublisher) uploadKey(tenant, id string) string {
	return blockCommitRoot + p.prefix + "/" + uploadTenantKey(tenant) + "/" + id
}

// PublishSeal publishes the canonical recovery manifest. Local checkpoint
// and journal files have their own durability and are outside this inventory.
func (p *S3BlockPublisher) PublishSeal(ctx context.Context, dir string, owner v2part.PartID, first, last uint64) error {
	call, cancel := context.WithTimeout(ctx, p.source.timeout)
	err := p.source.checkUnmanagedSealPublication(call, p.prefix)
	cancel()
	if err != nil {
		return err
	}
	return p.publishSeal(ctx, dir, owner, first, last, func(ctx context.Context) (context.Context, context.CancelFunc, error) {
		call, cancel := context.WithTimeout(ctx, p.source.timeout)
		if err := p.source.checkUnmanagedSealPublication(call, p.prefix); err != nil {
			cancel()
			return nil, nil, err
		}
		return call, cancel, nil
	})
}

func (p *S3BlockPublisher) PublishIntakeSeal(ctx context.Context, dir string, owner v2part.PartID, first, last uint64, lease *IntakeJournalLease) error {
	// No owner mutex is held during the payload uploads. The seal mutex
	// drains concurrent publications before this lease closes their range.
	lease.checkpoint.sealMu.Lock()
	defer lease.checkpoint.sealMu.Unlock()
	f := lease.CheckpointFrontier()
	if owner != f.Owner || first < f.Base.FirstLoose {
		return ErrIntakeFenced
	}
	return p.publishSeal(ctx, dir, owner, first, last, lease.SealCommitContext)
}

func (p *S3BlockPublisher) publishSeal(ctx context.Context, dir string, owner v2part.PartID, first, last uint64, fence func(context.Context) (context.Context, context.CancelFunc, error)) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	raw, err := readInventoryFile(root, floatManifest, maxInventoryBytes)
	if err != nil {
		return err
	}
	m, err := parseFloatSealManifest(raw, owner, first, last, floatIntakeStream)
	if err != nil {
		return err
	}
	parts := make([]publicationPart, 0, len(m.Parts))
	for _, name := range m.Parts {
		var pin v2part.Digest
		_, _ = hex.Decode(pin[:], []byte(name))
		parts = append(parts, publicationPart{
			name: name, pin: pin, membership: m.Membership[name], late: m.LateObjects[name],
		})
	}
	return p.publish(ctx, root, p.sealKey(owner, last), raw, parts, fence)
}

func (p *S3BlockPublisher) sealKey(owner v2part.PartID, last uint64) string {
	return sealCommitRoot + p.prefix + "/" + hex.EncodeToString(owner[:]) + "/" + sealSequence(last)
}

// VerifySealCommit checks the original manifest pin when local retention has
// already removed payloads that a first publication would need.
func (p *S3BlockPublisher) VerifySealCommit(ctx context.Context, owner v2part.PartID, last uint64, pin v2part.Digest) (err error) {
	if p.source.metrics != nil {
		ctx = prommetrics.WithOperation(ctx, prommetrics.SealUpload)
		defer func() { p.source.metrics.FinishObject(prommetrics.SealUpload, err) }()
	}
	ctx, cancel := context.WithTimeout(ctx, p.source.timeout)
	defer cancel()
	return p.verifyCommit(ctx, p.sealKey(owner, last), pin)
}

func (p *S3BlockPublisher) verifyCommit(ctx context.Context, key string, pin v2part.Digest) error {
	committed, err := p.source.readUploadSlot(ctx, key)
	if err != nil {
		return err
	}
	if committed != pin {
		return fmt.Errorf("%w: publication identity changed for %q", ErrS3Corrupt, key)
	}
	return nil
}

func (p *S3BlockPublisher) publish(ctx context.Context, root *os.Root, shard string, raw []byte, parts []publicationPart, fence func(context.Context) (context.Context, context.CancelFunc, error)) (err error) {
	if p.source.metrics != nil {
		ctx = prommetrics.WithOperation(ctx, prommetrics.SealUpload)
		defer func() { p.source.metrics.FinishObject(prommetrics.SealUpload, err) }()
	}
	ctx, cancel := context.WithTimeout(ctx, p.limit)
	defer cancel()
	pin := sha256.Sum256(raw)
	err = p.verifyCommit(ctx, shard, pin)
	if err == nil {
		return nil
	}
	if !errors.Is(err, ErrS3Incomplete) {
		return err
	}
	group, work := errgroup.WithContext(ctx)
	group.SetLimit(cap(p.slots))
	for _, part := range parts {
		if work.Err() != nil {
			break
		}
		group.Go(func() error { return p.putPart(work, root, shard, part, "") })
	}
	if err := group.Wait(); err != nil {
		return err
	}
	if err := p.put(ctx, s3ObjectKey(shard, "manifest", pin), bytes.NewReader(raw), int64(len(raw)), pin); err != nil {
		return err
	}
	if fence != nil {
		call, cancel, err := fence(ctx)
		if err != nil {
			return err
		}
		defer cancel()
		ctx = call
	}
	return p.put(ctx, shard, bytes.NewReader(pin[:]), int64(len(pin)), sha256.Sum256(pin[:]))
}

func (p *S3BlockPublisher) putPart(ctx context.Context, root *os.Root, shard string, entry publicationPart, dataClass types.StorageClass) error {
	part, err := root.OpenRoot(entry.name)
	if err != nil {
		return err
	}
	defer part.Close()
	raw, err := readInventoryFile(part, descriptorName, maxDescriptorBytes)
	if err != nil {
		return err
	}
	d, err := readPartDescriptor(bytes.NewReader(raw), entry.pin)
	if err != nil {
		return err
	}
	refs := []blob{d.Files[0], d.Files[1]}
	kinds := []string{"data", "index"}
	if ref := entry.membership; ref != (blob{}) {
		if d.SourceRows > ref.Bytes-uint64(len(ownerMembershipMagic)) {
			return fmt.Errorf("%w: invalid seal membership index for %q", ErrS3Corrupt, shard)
		}
		refs, kinds = append(refs, ref), append(kinds, "membership")
	}
	if ref := entry.late; ref != (blob{}) {
		refs, kinds = append(refs, ref), append(kinds, "late")
	}
	for i, ref := range refs {
		kind := kinds[i]
		f, err := part.Open(ref.Name)
		if err != nil {
			return err
		}
		var class types.StorageClass
		if kind == "data" {
			class = dataClass
		}
		err = p.putObject(ctx, s3ObjectKey(shard, kind, ref.SHA256), f, int64(ref.Bytes), ref.SHA256, class)
		if err = errors.Join(err, f.Close()); err != nil {
			return err
		}
	}
	return p.put(ctx, s3ObjectKey(shard, "descriptor", entry.pin), bytes.NewReader(raw), int64(len(raw)), entry.pin)
}

func (p *S3BlockPublisher) put(ctx context.Context, key string, body io.Reader, size int64, digest v2part.Digest) error {
	return p.putObject(ctx, key, body, size, digest, "")
}

type compactArchiveWriteKey struct{}

// Conditional creation prevents retries and concurrent publishers from
// replacing any object. Verify an existing object before counting it as sent.
func (p *S3BlockPublisher) putObject(ctx context.Context, key string, body io.Reader, size int64, digest v2part.Digest, class types.StorageClass) error {
	call, cancel := context.WithTimeout(ctx, p.source.timeout)
	defer cancel()
	select {
	case p.slots <- struct{}{}:
	case <-call.Done():
		return call.Err()
	}
	defer func() { <-p.slots }()
	if p.reclaim != nil && p.reclaim.ownsPublication(key) {
		fenced, release, err := p.reclaim.publicationContext(call)
		if err != nil {
			return err
		}
		defer release()
		call = fenced
		use := stockPublication
		if strings.HasPrefix(key, p.reclaim.basePrefix) {
			use = stockReclamation
		}
		if err := p.reclaim.stock.reserve(key, uint64(size), use); err != nil {
			return err
		}
	}
	checksum := base64.StdEncoding.EncodeToString(digest[:])
	archive, _ := ctx.Value(compactArchiveWriteKey{}).(bool)
	out, err := p.source.client.PutObject(call, &s3.PutObjectInput{
		Bucket: aws.String(p.source.bucket), Key: aws.String(key), Body: body,
		ContentLength: aws.Int64(size), IfNoneMatch: aws.String("*"), ChecksumSHA256: &checksum,
		StorageClass: class,
	})
	if err == nil {
		if tags, ok := ctx.Value(compactWriteTagsKey{}).(*compactWriteTags); ok {
			tags.record(key, out.ETag, out.ChecksumSHA256, out.ChecksumType, out.ServerSideEncryption,
				out.SSECustomerAlgorithm != nil || out.SSEKMSKeyId != nil)
		}
		putSum := aws.ToString(out.ChecksumSHA256)
		switch {
		case archive:
			if putSum != "" && putSum != checksum && (out.ChecksumType == "" || out.ChecksumType == types.ChecksumTypeFullObject) {
				return fmt.Errorf("%w: PUT checksum differs for %q", ErrS3Corrupt, key)
			}
			confirmed, err := p.source.confirmCompactArchiveWrite(call, key, size, digest, out)
			if err != nil {
				slog.DebugContext(call, "compact archive object verification", "key", key, "evidence", "refused", "err", err)
				return err
			}
			if confirmed {
				return nil
			}
		case !p.writerChecksums || putSum == checksum:
			return nil
		case putSum != "":
			return fmt.Errorf("%w: PUT checksum differs for %q", ErrS3Corrupt, key)
		}
	} else if !uploadConflict(err) {
		return fmt.Errorf("PUT %q: %w", key, err)
	}
	if archive {
		// Missing evidence includes a conflict on an interrupted attempt,
		// which cannot supply the version from the original PUT.
		slog.DebugContext(call, "compact archive object verification", "key", key, "evidence", "body-readback")
	} else if p.writerChecksums {
		confirmed, err := p.source.confirmObjectChecksum(call, key, size, digest)
		if err != nil || confirmed {
			return err
		}
	}
	remote, err := p.source.get(call, key, 0, 0, size)
	if err != nil {
		return err
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(remote, size+1))
	if err = closeS3Body(remote, err); err != nil {
		return err
	}
	if n != size || !bytes.Equal(h.Sum(nil), digest[:]) {
		return fmt.Errorf("%w: published object differs for %q", ErrS3Corrupt, key)
	}
	return nil
}

// confirmObjectChecksum checks publication receipts, treating an unexpected
// supplied checksum as a conflict with the object we attempted to publish.
func (s *s3ReadSource) confirmObjectChecksum(ctx context.Context, key string, size int64, digest v2part.Digest) (bool, error) {
	out, err := s.headObjectChecksum(ctx, key)
	if err != nil || out == nil {
		return false, err
	}
	if aws.ToInt64(out.ContentLength) != size {
		return false, fmt.Errorf("%w: object length differs for %q", ErrS3Corrupt, key)
	}
	sum := aws.ToString(out.ChecksumSHA256)
	if sum == "" || out.ChecksumType == types.ChecksumTypeComposite {
		return false, nil
	}
	if sum != base64.StdEncoding.EncodeToString(digest[:]) {
		return false, fmt.Errorf("%w: object checksum differs for %q", ErrS3Corrupt, key)
	}
	return true, nil
}

// A normal PUT has no object length in its response. Check the current
// representation, which is the one catalog readers will fetch. A version
// ID or a strong ETag binds the HEAD to the successful conditional PUT.
func (s *s3ReadSource) confirmCompactArchiveWrite(ctx context.Context, key string, size int64, digest v2part.Digest, put *s3.PutObjectOutput) (bool, error) {
	version, tag := aws.ToString(put.VersionId), aws.ToString(put.ETag)
	versioned := version != "" && version != "null"
	strongTag := len(tag) > 2 && tag[0] == '"' && tag[len(tag)-1] == '"' && !strings.ContainsAny(tag[1:len(tag)-1], `" `+"\t")
	if !versioned && !strongTag {
		return false, nil
	}
	var match *string
	if strongTag {
		match = &tag
	}
	head, err := s.headObjectChecksumMatching(ctx, key, match)
	if err != nil || head == nil {
		return false, err
	}
	headVersion, headTag := aws.ToString(head.VersionId), aws.ToString(head.ETag)
	if headVersion != "" && headVersion != "null" && headVersion != version ||
		strongTag && headTag != "" && headTag != tag {
		return false, fmt.Errorf("%w: object identity changed after PUT for %q", ErrS3Corrupt, key)
	}
	if head.ContentLength != nil && *head.ContentLength != size {
		return false, fmt.Errorf("%w: object length differs for %q", ErrS3Corrupt, key)
	}
	sum, full := fullObjectSHA256(head)
	if full && sum != digest {
		return false, fmt.Errorf("%w: object checksum differs for %q", ErrS3Corrupt, key)
	}
	same := versioned && headVersion == version || !versioned && strongTag && headTag == tag
	if same && full && head.ContentLength != nil {
		slog.DebugContext(ctx, "compact archive object verification", "key", key, "evidence", "checksum-head")
		return true, nil
	}
	return false, nil
}

func (s *s3ReadSource) headObjectChecksum(ctx context.Context, key string) (*s3.HeadObjectOutput, error) {
	return s.headObjectChecksumMatching(ctx, key, nil)
}

func (s *s3ReadSource) headObjectChecksumMatching(ctx context.Context, key string, etag *string) (*s3.HeadObjectOutput, error) {
	call, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	select {
	case s.slots <- struct{}{}:
	case <-call.Done():
		return nil, call.Err()
	}
	defer func() { <-s.slots }()
	out, err := s.client.HeadObject(call, &s3.HeadObjectInput{
		Bucket: &s.bucket, Key: &key, ChecksumMode: types.ChecksumModeEnabled, IfMatch: etag,
	})
	if err != nil {
		var response *smithyhttp.ResponseError
		if errors.As(err, &response) {
			switch response.HTTPStatusCode() {
			case http.StatusBadRequest, http.StatusForbidden, http.StatusMethodNotAllowed, http.StatusNotImplemented:
				// Some stores or KMS policies allow ordinary GETs but
				// do not support checksum mode on HEAD requests.
				return nil, nil
			case http.StatusNotFound:
				return nil, fmt.Errorf("%w: missing object %q", ErrS3Incomplete, key)
			case http.StatusPreconditionFailed:
				if etag != nil {
					return nil, fmt.Errorf("%w: object identity changed after PUT for %q", ErrS3Corrupt, key)
				}
			}
		}
		return nil, fmt.Errorf("HEAD %q: %w", key, err)
	}
	return out, nil
}

// ErrUploadPublication keeps an accepted upload retryable when S3 is
// unavailable. Invalid blocks still follow the terminal validation path.
var ErrUploadPublication = errors.New("Prometheus S3 upload publication unavailable")

// EnableS3 mounts remote commits before the upload API resumes accepted
// finishes. A previously committed local upload is published under the same ID.
func (s *UploadedBlocks) EnableS3(ctx context.Context, publisher *S3BlockPublisher) (err error) {
	if publisher.source.metrics != nil {
		ctx = prommetrics.WithOperation(ctx, prommetrics.Refresh)
		defer func() { publisher.source.metrics.FinishObject(prommetrics.Refresh, err) }()
	}
	ctx, cancel := context.WithTimeout(ctx, publisher.limit)
	defer cancel()
	for _, block := range s.reader.blocks {
		if !block.uploaded {
			continue
		}
		m := block.manifest
		if err := publisher.publishUpload(ctx, filepath.Join(s.dir, uploadTenantKey(m.Tenant), m.Block), m); err != nil {
			return err
		}
	}
	prefix := blockCommitRoot + publisher.prefix + "/"
	keys, err := publisher.source.listUploadSlots(ctx, prefix, false)
	if err != nil {
		return err
	}
	slices.Sort(keys)
	for _, key := range keys {
		tenantKey, id, _ := strings.Cut(strings.TrimPrefix(key, prefix), "/")
		pin, err := publisher.source.readUploadSlot(ctx, key)
		if err != nil {
			return err
		}
		block, err := publisher.source.openUploadPublication(ctx, key, pin, tenantKey, id)
		if err != nil {
			return err
		}
		if s.Published(block.manifest.Tenant, id) {
			if err := block.close(); err != nil {
				return err
			}
		} else {
			s.reader.installUploadedBlock(block)
		}
		pending := filepath.Join(s.dir, tenantKey, ".pending-"+id)
		if err := os.RemoveAll(pending); err != nil {
			slog.Error("remove recovered Prometheus import staging", "block", id, "error", err)
		}
	}
	s.remote = publisher
	return nil
}
