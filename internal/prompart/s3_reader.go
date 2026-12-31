package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"github.com/go-graphite/go-carbon/internal/s3store"
)

const (
	defaultS3ConcurrentGets = 8
	maxS3ConcurrentGets     = 32
	defaultS3StartupTimeout = 10 * time.Minute
	defaultS3RequestTimeout = 30 * time.Second
)

var (
	ErrS3Incomplete = errors.New("committed Prometheus S3 object missing")
	ErrS3Corrupt    = errors.New("invalid committed Prometheus S3 object")
)

// S3ReadConfig pins one or more immutable sealed block inventories. It exposes
// only reads. StartupTimeout bounds the entire open and RequestTimeout bounds
// each GET, including slot admission, SDK retries and reading the response.
type S3ReadConfig struct {
	Metrics               *prommetrics.Owner
	Client                s3store.Config
	Bucket                string
	Manifests             map[string]string // Publication shard to manifest SHA-256.
	BlockUploadsPrefix    string            // Discover immutable upload and seal commits.
	CatalogPrefix         string            // Discover verified compact generations.
	RequireManagedCompact bool              // Refuse to mount without the compact registry and a hold.
	RefreshInterval       time.Duration     // Zero uses the default on a discovered inventory.
	ConcurrentGets        int
	QueryReadWorkers      int // Zero and one retain the original serial range path.
	StartupTimeout        time.Duration
	RequestTimeout        time.Duration
	CachePath             string // Absolute directory. An empty path and zero budget disable disk caching.
	CacheBytes            int64
	CacheIntakeSealsOnly  bool // Reserve the disk cache for discovered intake-seal data.
}

func (c S3ReadConfig) Validate(options ReaderOptions) error {
	if err := options.Validate(); err != nil {
		return err
	}
	if options.MmapIndexDir != "" || options.UseImportedIndexes || options.IndexReceiptDir != "" ||
		options.SparseIndexMinAge != 0 || options.RowReadBytes != 0 || options.LabelResidentBytes != 0 {
		return errors.New("Prometheus S3 inventory does not support local index options")
	}
	dynamic := c.BlockUploadsPrefix != "" || c.CatalogPrefix != ""
	if c.Bucket == "" || c.Client.Region == "" || len(c.Manifests) == 0 && !dynamic {
		return errors.New("Prometheus S3 inventory requires a bucket, region and manifest pins or a discovery prefix")
	}
	if c.BlockUploadsPrefix != "" && !validBlockUploadsPrefix(c.BlockUploadsPrefix) {
		return errors.New("Prometheus S3 block-uploads-prefix must be at most 160 letters, digits, hyphens or underscores")
	}
	if c.CatalogPrefix != "" && !validBlockUploadsPrefix(c.CatalogPrefix) {
		return errors.New("Prometheus S3 managed-retention-catalog-prefix must be at most 160 letters, digits, hyphens or underscores")
	}
	if c.RequireManagedCompact && (c.CatalogPrefix == "" || len(c.Manifests) != 0) {
		return errors.New("managed compact readers require a catalog prefix and no unregistered static manifests")
	}
	if c.RefreshInterval < 0 || c.RefreshInterval > 0 && !dynamic {
		return errors.New("Prometheus S3 refresh interval requires a discovery prefix and must be non-negative")
	}
	if c.Client.Endpoint != "" {
		u, err := url.Parse(c.Client.Endpoint)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" ||
			u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
			return errors.New("Prometheus S3 endpoint must be an HTTP(S) URL without credentials, query or fragment")
		}
	}
	if c.ConcurrentGets < 0 || c.ConcurrentGets > maxS3ConcurrentGets {
		return fmt.Errorf("Prometheus S3 concurrent-gets must be between 0 and %d", maxS3ConcurrentGets)
	}
	if c.QueryReadWorkers < 0 || c.QueryReadWorkers > maxS3ConcurrentGets {
		return fmt.Errorf("Prometheus S3 query-read-workers must be between 0 and %d", maxS3ConcurrentGets)
	}
	if c.StartupTimeout < 0 || c.RequestTimeout < 0 {
		return errors.New("Prometheus S3 timeouts must be non-negative")
	}
	if c.CacheBytes < 0 || (c.CachePath == "") != (c.CacheBytes == 0) ||
		c.CachePath != "" && !filepath.IsAbs(c.CachePath) {
		return errors.New("Prometheus S3 cache requires an absolute cache-path and a positive cache-bytes budget")
	}
	if c.CacheIntakeSealsOnly && (c.CacheBytes == 0 || !dynamic) {
		return errors.New("Prometheus S3 cache-intake-seals-only requires a disk cache and block-uploads-prefix or managed-retention-catalog-prefix")
	}
	for _, shard := range slices.Sorted(maps.Keys(c.Manifests)) {
		if shard == "" || len(shard) > 160 || len(c.Manifests[shard]) != 2*sha256.Size {
			return fmt.Errorf("invalid committed manifest pin for shard %q", shard)
		}
		var pin v2part.Digest
		if _, err := hex.Decode(pin[:], []byte(c.Manifests[shard])); err != nil || pin == (v2part.Digest{}) {
			return fmt.Errorf("invalid committed manifest pin for shard %q", shard)
		}
	}
	return nil
}

type s3ReadSource struct {
	metrics            *prommetrics.Owner
	client             *s3.Client
	bucket             string
	slots              chan struct{}
	timeout            time.Duration
	namespace          string
	cache              *s3Cache
	sealCache          *s3Cache
	ranges             s3RangeMemo
	startupBytesHashed atomic.Uint64
	indexCache         localIndexCache
}

type s3PartData struct {
	source      *s3ReadSource
	cache       *s3Cache
	key         string
	size        int64
	digests     []v2part.Digest
	cacheKey    v2part.Digest
	publication v2part.Digest
}

// OpenS3Reader verifies and pins a snapshot. Only the canonical query indexes
// and frame locations and digests are retained. Data reads use verified ranges.
func OpenS3Reader(ctx context.Context, cfg S3ReadConfig, options ReaderOptions) (_ *Reader, err error) {
	if err := cfg.Validate(options); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, s3StartupTimeout(cfg))
	defer cancel()
	r := newReader(options)
	defer func() {
		if err != nil {
			err = errors.Join(err, r.close(true))
		}
	}()
	s, err := newS3ReadSource(cfg, r, options)
	if err != nil {
		return nil, err
	}
	var static map[string]struct{}
	if cfg.CatalogPrefix != "" && len(cfg.Manifests) != 0 {
		static = make(map[string]struct{})
	}
	type blockID struct{ tenant, block string }
	seen := make(map[blockID]struct{}, len(cfg.Manifests))
	for _, shard := range slices.Sorted(maps.Keys(cfg.Manifests)) {
		var pin v2part.Digest
		_, _ = hex.Decode(pin[:], []byte(cfg.Manifests[shard])) // Validated above.
		m, err := s.readManifest(ctx, shard, pin)
		if err != nil {
			return nil, fmt.Errorf("open S3 inventory %q: %w", shard, err)
		}
		id := blockID{m.Tenant, m.Block}
		if _, ok := seen[id]; ok {
			return nil, fmt.Errorf("%w: duplicate block %q for tenant %q", ErrS3Corrupt, id.block, id.tenant)
		}
		seen[id] = struct{}{}
		block, err := openInventoryParts(ctx, m, func(ctx context.Context, entry inventoryPart) (sealedPart, error) {
			return s.openPart(ctx, shard, pin, m, entry)
		})
		if err != nil {
			return nil, fmt.Errorf("open S3 inventory %q: %w", shard, err)
		}
		block.manifestPin = pin
		r.blocks = append(r.blocks, block)
		if static != nil {
			if err := holdCatalogPublication(static, shard, pin, []sealedBlock{block}); err != nil {
				return nil, err
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.sortBlocks()
	r.versions.enabled = true
	if cfg.BlockUploadsPrefix != "" || cfg.CatalogPrefix != "" {
		discovery := &s3PublicationDiscovery{source: s, prefix: cfg.BlockUploadsPrefix, timeout: s3StartupTimeout(cfg),
			loaded: make(map[string]struct{})}
		if cfg.CatalogPrefix != "" {
			discovery.catalog = &s3CatalogDiscovery{prefix: cfg.CatalogPrefix, static: static, compactManaged: cfg.RequireManagedCompact}
		}
		// All seal opens share the source's existing GET slots. Block
		// uploads and periodic refresh retain their serial admission.
		if err := discovery.refresh(ctx, r, cap(s.slots)); err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		r.startPublicationRefresh(discovery, cfg.RefreshInterval)
	}
	r.s3StartupBytesHashed = s.startupBytesHashed.Load()
	return r, nil
}

func s3StartupTimeout(cfg S3ReadConfig) time.Duration {
	if cfg.StartupTimeout != 0 {
		return cfg.StartupTimeout
	}
	return defaultS3StartupTimeout
}

func newS3ReadSource(cfg S3ReadConfig, r *Reader, options ReaderOptions) (*s3ReadSource, error) {
	if cfg.ConcurrentGets == 0 {
		cfg.ConcurrentGets = defaultS3ConcurrentGets
	}
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = defaultS3RequestTimeout
	}
	if cfg.Metrics != nil {
		cfg.Client.APIOptions = append(cfg.Client.APIOptions, cfg.Metrics.S3APIOption(prommetrics.Reader))
		cfg.Metrics.EnableObject(prommetrics.Refresh)
	}
	client, err := s3store.NewClient(cfg.Client)
	if err != nil {
		return nil, err
	}
	s := &s3ReadSource{metrics: cfg.Metrics, client: client, bucket: cfg.Bucket, slots: make(chan struct{}, cfg.ConcurrentGets), timeout: cfg.RequestTimeout}
	s.ranges.budget = s3RangeMemoBytes
	r.s3QueryWorkers = min(cfg.QueryReadWorkers, cfg.ConcurrentGets)
	r.indexCache.sparseFrames = &byteCache[blockKey, []byte]{budget: SparseFrameCacheBytes}
	if r.caches != nil && options.PostingsCacheBytes > 0 {
		r.indexCache.sparsePostings = &r.caches.postings
	}
	s.indexCache = r.indexCache
	if cfg.CacheBytes > 0 {
		cache, err := openS3Cache(cfg.CachePath, cfg.CacheBytes)
		if err != nil {
			return nil, fmt.Errorf("open Prometheus S3 cache %q: %w", cfg.CachePath, err)
		}
		s.sealCache, r.s3Cache = cache, cache
		if !cfg.CacheIntakeSealsOnly {
			s.cache = cache
		}
		s.namespace = fmt.Sprintf("%q %q %q %t", cfg.Client.Endpoint, cfg.Client.Region, cfg.Bucket, cfg.Client.PathStyle)
	}
	return s, nil
}

func (s *s3ReadSource) openPart(ctx context.Context, shard string, publication v2part.Digest, m importedInventory, entry inventoryPart) (sealedPart, error) {
	pin, err := entry.digest()
	if err != nil {
		return sealedPart{}, err
	}
	key := s3ObjectKey(shard, "descriptor", pin)
	raw, err := s.readPinned(ctx, publication, key, pin, maxDescriptorBytes)
	if err != nil {
		return sealedPart{}, err
	}
	d, err := parsePartDescriptor(raw)
	if err != nil {
		return sealedPart{}, fmt.Errorf("%w: parse %q: %w", ErrS3Corrupt, key, err)
	}
	// The separate publication export preserves the original import's
	// sealed byte accounting and its part-size cap.
	canonicalSize := len(raw)
	if d.FrameTable != nil {
		canonical := d
		canonical.FrameTable = nil
		sealed, err := canonical.seal()
		if err != nil {
			return sealedPart{}, fmt.Errorf("%w: %w", ErrS3Corrupt, err)
		}
		canonicalSize = len(sealed)
	}
	size := d.Files[0].Bytes + d.Files[1].Bytes
	if size > math.MaxUint64-uint64(canonicalSize) {
		return sealedPart{}, fmt.Errorf("%w: sealed part size overflows", ErrS3Corrupt)
	}
	if err := validateInventoryDescriptor(m, entry, d, size+uint64(canonicalSize)); err != nil {
		return sealedPart{}, fmt.Errorf("%w: %w", ErrS3Corrupt, err)
	}
	if d.FrameTable != nil {
		return s.openFrameTable(ctx, shard, publication, d)
	}
	out, err := s.openIndex(ctx, shard, publication, d)
	if err != nil {
		return sealedPart{}, err
	}
	if err := s.openData(ctx, s.cache, shard, publication, &out); err != nil {
		return sealedPart{}, err
	}
	return out, nil
}

func (s *s3ReadSource) openIndex(ctx context.Context, shard string, publication v2part.Digest, d partDescriptor) (sealedPart, error) {
	return s.openIndexWithPolicy(ctx, shard, publication, d, true)
}

func (s *s3ReadSource) openIndexWithPolicy(ctx context.Context, shard string, publication v2part.Digest, d partDescriptor, indexed bool) (sealedPart, error) {
	ref := d.Files[1]
	key := s3ObjectKey(shard, "index", ref.SHA256)
	var part sealedPart
	err := s.readStartupObject(ctx, s.cache, publication, key, ref.SHA256, int64(ref.Bytes), 0, 0,
		func(src io.Reader, cached *s3CacheFile) ([]s3FrameRecordData, error) {
			index, err := newPartInputWithVerification(src, ref, floatIndexMagic, true, nil, cached == nil)
			if err != nil {
				return nil, err
			}
			defer index.close()
			p := &partReader{desc: d, index: index, offset: uint64(len(d.dataMagic())), rawBytes: d.DataRawBytes}
			part, err = decodeSealedRows(ctx, p, nil, indexed)
			return nil, err
		})
	if err != nil {
		return sealedPart{}, err
	}
	return part, nil
}

func (s *s3ReadSource) partData(cache *s3Cache, shard string, publication v2part.Digest, ref blob) *s3PartData {
	remote := &s3PartData{
		source: s, cache: cache, key: s3ObjectKey(shard, "data", ref.SHA256), size: int64(ref.Bytes), publication: publication,
	}
	if cache != nil {
		remote.cacheKey = s3CacheDigest(s, publication, remote.key, ref.SHA256, 0, 0)
	}
	return remote
}

func (s *s3ReadSource) openData(ctx context.Context, cache *s3Cache, shard string, publication v2part.Digest, out *sealedPart) error {
	ref := out.desc.Files[0]
	remote := s.partData(cache, shard, publication, ref)
	count := (out.desc.DataRawBytes-1)/dataBlockSize + 1
	// Parts with too many frames still open normally, without a disk entry.
	records := int(min(count, maxS3FrameRecords+1))
	err := s.readStartupObject(ctx, cache, publication, remote.key, ref.SHA256, remote.size, 0, records,
		func(src io.Reader, cached *s3CacheFile) ([]s3FrameRecordData, error) {
			if cached != nil {
				if err := remote.loadFrameTable(out, count, cached.frames); err != nil {
					return nil, err
				}
				return nil, nil
			}
			var digests []v2part.Digest
			frames, err := scanDataFrames(ctx, src, out.desc, func(frame []byte) error {
				if len(digests) == 0 {
					if err := checkS3DataHeader(frame, out.desc.dataMagic()); err != nil {
						return err
					}
				}
				digests = append(digests, sha256.Sum256(frame))
				return nil
			})
			if err != nil {
				return nil, err
			}
			out.frames, remote.digests = frames, digests
			if cache == nil || records > maxS3FrameRecords {
				return nil, nil
			}
			table := make([]s3FrameRecordData, len(frames))
			for i := range frames {
				table[i] = s3FrameRecordData{offset: frames[i], digest: digests[i]}
			}
			return table, nil
		})
	if err == nil {
		out.s3Data = remote
	}
	return err
}

func checkS3DataHeader(frame []byte, magic string) error {
	reader, err := newPartFrameReader(bytes.NewReader(frame))
	if err != nil {
		return err
	}
	defer reader.dec.Close()
	if err := reader.nextFrame(); err != nil {
		return err
	}
	if !bytes.HasPrefix(reader.raw, []byte(magic)) {
		return errors.New("invalid sealed data header")
	}
	return nil
}

func (p *s3PartData) loadFrameTable(out *sealedPart, count uint64, table []s3FrameRecordData) error {
	if uint64(len(table)) != count || len(table) == 0 || table[0].offset != int64(len(compressedMagic)) {
		return errors.New("invalid cached frame count or first offset")
	}
	for i, frame := range table {
		end := p.size
		if i+1 < len(table) {
			end = table[i+1].offset
		}
		if end <= frame.offset || end > p.size || end-frame.offset > 8+maxStoredBlockSize {
			return errors.New("invalid cached frame offset")
		}
	}
	out.frames = make([]int64, len(table))
	p.digests = make([]v2part.Digest, len(table))
	for i, frame := range table {
		out.frames[i], p.digests[i] = frame.offset, frame.digest
	}
	return nil
}

// S3StartupBytesHashed reports canonical object bytes verified on this open.
// Receipt checksums and derived per-frame digests are accounted separately
// from this count of S3 inventory bytes.
func (r *Reader) S3StartupBytesHashed() uint64 {
	return r.s3StartupBytesHashed
}

func (p *s3PartData) readFrame(ctx context.Context, id uint64, off, size int64, scratch *[]byte) ([]byte, error) {
	s := p.source
	var rangeKey v2part.Digest
	if p.cache != nil {
		if cap(*scratch) < int(size) {
			*scratch = make([]byte, size)
		}
		dst := (*scratch)[:size]
		if ok, err := p.cache.readAt(p.cacheKey, dst, off); err != nil || ok {
			return dst, err
		}
		rangeKey = s3CacheDigest(s, p.publication, p.key, p.digests[id], off, size)
		if ok, err := p.cache.readAt(rangeKey, dst, 0); err != nil || ok {
			return dst, err
		}
	}
	f := s3FrameRange{offset: off, end: off + size, digest: p.digests[id]}
	object := s3FrameObject{source: s, key: p.key, size: p.size, publication: p.publication}
	data, err := object.verifiedRange(ctx, nil, off, off+size, func(data []byte) error {
		return object.verifyFrame(f, data)
	})
	if err != nil {
		return nil, err
	}
	if p.cache != nil {
		if err := p.cache.saveRange(ctx, rangeKey, data); err != nil {
			return nil, fmt.Errorf("cache S3 frame for %q: %w", p.key, err)
		}
	}
	return data, nil
}

func (s *s3ReadSource) get(ctx context.Context, key string, off, size, total int64) (_ *s3ObjectBody, err error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	var metrics *prommetrics.Owner
	if s.metrics != nil {
		metrics = s.metrics.ReaderMetrics(ctx)
	}
	defer func() {
		if err != nil {
			cancel()
			metrics.FinishObject(prommetrics.Reader, err)
		}
	}()
	select {
	case s.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if lease, ok := ctx.Value(catalogReadLeaseKey{}).(*catalogReadLease); ok && lease.remaining() <= 0 {
		<-s.slots
		return nil, ErrS3CatalogCoverage
	}
	input := &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)}
	wantRange, wantLength := "", total
	if size > 0 {
		input.Range = aws.String(fmt.Sprintf("bytes=%d-%d", off, off+size-1))
		wantRange = fmt.Sprintf("bytes %d-%d/%d", off, off+size-1, total)
		wantLength = size
	}
	out, err := s.client.GetObject(ctx, input, func(o *s3.Options) {
		// Validate the pinned object or frame ourselves, including endpoints
		// that report a whole-object checksum on byte-range responses.
		o.ResponseChecksumValidation = aws.ResponseChecksumValidationWhenRequired
	})
	if err != nil {
		<-s.slots
		return nil, s3ReadError("GET", key, err)
	}
	body := &s3ObjectBody{ReadCloser: out.Body, slots: s.slots, cancel: cancel, length: out.ContentLength, etag: aws.ToString(out.ETag)}
	if aws.ToString(out.ContentRange) != wantRange || wantLength > 0 && body.length != nil && *body.length != wantLength {
		return nil, closeS3Body(body, fmt.Errorf("%w: invalid length or Content-Range for %q", ErrS3Corrupt, key))
	}
	body.metrics = metrics
	return body, nil
}

func s3ReadError(method, key string, err error) error {
	var api smithy.APIError
	var response *smithyhttp.ResponseError
	if (errors.As(err, &response) && response.HTTPStatusCode() == http.StatusNotFound) ||
		(errors.As(err, &api) && (api.ErrorCode() == "NoSuchBucket" || api.ErrorCode() == "NoSuchKey")) {
		err = errors.Join(ErrS3Incomplete, err)
	}
	return fmt.Errorf("%s %q: %w", method, key, err)
}

type s3ObjectBody struct {
	io.ReadCloser
	metrics *prommetrics.Owner
	slots   chan struct{}
	cancel  context.CancelFunc
	length  *int64
	etag    string
}

func closeS3Body(body *s3ObjectBody, err error) error {
	defer body.cancel()
	defer func() { <-body.slots }()
	err = errors.Join(err, body.Close())
	body.metrics.FinishObject(prommetrics.Reader, err)
	return err
}
