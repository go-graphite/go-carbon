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
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// A compact closure receipt records the results of parsing immutable archive
// generations. A retained generation still needs a fresh check at its own
// endpoint. Only callers in the same verification may share that check.
type compactClosureReceipt struct {
	Version int
	Binding v2part.Digest
	Mirror  bool
	Root    string
	Catalog queryCatalog
	Archive []verifiedCompactArchive // In the order of the single owner's generations.
}

type verifiedCompactArchive struct {
	Bodies   bool // The index and sample stream were opened and validated.
	Objects  []compactArchiveObject
	Coverage *compactArchiveCoverage `json:",omitempty"`
}

type compactArchiveObject struct {
	Pin         v2part.Digest
	Size        int64
	ContentETag string `json:",omitempty"`
}

// Compact archive manifests cannot reference loose sidecars and compact
// descriptors cannot reference frame tables. Store the manifest followed by
// the descriptor, data and index of each part, without duplicating S3 keys.
var compactArchivePartKinds = [...]string{"descriptor", "data", "index"}

func (a verifiedCompactArchive) key(shard string, i int) string {
	kind := "manifest"
	if i != 0 {
		kind = compactArchivePartKinds[(i-1)%len(compactArchivePartKinds)]
	}
	return s3ObjectKey(shard, kind, a.Objects[i].Pin)
}

type compactClosureCache struct {
	latest atomic.Pointer[compactClosureReceipt]
	mu     sync.Mutex
	path   string
}

// Leave space for the bounded catalog root plus the receipt records. This is
// an acceleration file. A missing, oversized or damaged file takes the walk.
const compactClosureReceiptLimit = 64 << 20

func (cache *compactClosureCache) load(path string, binding v2part.Digest, mirror bool) {
	cache.path = path
	if r := readCompactClosureReceipt(path, binding, mirror); r != nil {
		cache.latest.Store(r)
	}
}

func readCompactClosureReceipt(path string, binding v2part.Digest, mirror bool) *compactClosureReceipt {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, compactClosureReceiptLimit+1))
	if err != nil || len(raw) <= sha256.Size || len(raw) > compactClosureReceiptLimit {
		return nil
	}
	payload := raw[sha256.Size:]
	if digest := sha256.Sum256(payload); !bytes.Equal(raw[:sha256.Size], digest[:]) {
		return nil
	}
	var r compactClosureReceipt
	if json.Unmarshal(payload, &r) != nil || r.Version != 1 || r.Binding != binding || r.Mirror != mirror ||
		!r.Catalog.CompactOnly || len(r.Catalog.Owners) != 1 {
		return nil
	}
	_, pin, err := catalogRootBytes(r.Catalog)
	generations := r.Catalog.Owners[0].Generations
	if err != nil || hex.EncodeToString(pin[:]) != r.Root || len(r.Archive) != len(generations) {
		return nil
	}
	for i, a := range r.Archive {
		if len(a.Objects) == 0 || (len(a.Objects)-1)%len(compactArchivePartKinds) != 0 ||
			a.Objects[0].Pin != mustCatalogPin(generations[i].Manifest) ||
			a.Coverage != nil && !a.validCoverage() {
			return nil
		}
		for _, o := range a.Objects {
			if o.Size <= 0 || o.Pin == (v2part.Digest{}) || o.ContentETag != "" && !validCompactContentETag(o.ContentETag) {
				return nil
			}
		}
	}
	return &r
}

func (cache *compactClosureCache) store(r *compactClosureReceipt) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if old := cache.latest.Load(); old != nil {
		if !r.Catalog.follows(old.Catalog) {
			// A paused operation can finish after a later root was verified.
			return
		}
		if r.Root == old.Root {
			merged := *r
			merged.Archive = slices.Clone(r.Archive)
			upgraded := false
			for i, a := range r.Archive {
				prior := old.Archive[i]
				if prior.Bodies && !a.Bodies {
					prior.inheritContentETags(a)
					a = prior
				} else {
					a.inheritContentETags(prior)
				}
				if a.Coverage == nil {
					a.Coverage = prior.Coverage
				}
				upgraded = upgraded || a.Bodies != prior.Bodies || a.Coverage != prior.Coverage || !slices.Equal(a.Objects, prior.Objects)
				merged.Archive[i] = a
			}
			if !upgraded {
				return
			}
			r = &merged
		}
	}
	cache.latest.Store(r)
	if cache.path != "" {
		if err := writeCompactClosureReceipt(cache.path, r); err != nil {
			slog.Warn("write Prometheus compact closure receipt", "error", err)
		}
	}
}

func writeCompactClosureReceipt(path string, r *compactClosureReceipt) error {
	raw, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if len(raw) > compactClosureReceiptLimit-sha256.Size {
		return nil
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".compact-closure-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	digest := sha256.Sum256(raw)
	_, err = f.Write(digest[:])
	if err == nil {
		_, err = f.Write(raw)
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

// compactClosureArchive returns a receipt only for the exact generation
// pinned by this root. An amendment or altered tenant bounds must be parsed.
func compactClosureArchive(r *compactClosureReceipt, g catalogGeneration) (verifiedCompactArchive, bool) {
	if r == nil {
		return verifiedCompactArchive{}, false
	}
	i, ok := compactGenerationIndex(r.Catalog.Owners[0].Generations, g)
	if !ok {
		return verifiedCompactArchive{}, false
	}
	return r.Archive[i], true
}

func compactGenerationIndex(generations []catalogGeneration, g catalogGeneration) (int, bool) {
	i, ok := slices.BinarySearchFunc(generations, g.Last, func(a catalogGeneration, last uint64) int {
		return cmp.Compare(a.Last, last)
	})
	if !ok {
		return 0, false
	}
	return i, sameCatalogGeneration(generations[i], g)
}

type compactClosureInputs struct {
	previous   *compactClosureReceipt // Structural evidence at this endpoint.
	checked    *compactClosureReceipt // Already checked in this same operation.
	copiedFrom *compactClosureReceipt // Structural evidence from the source bucket.
	floor      queryCatalog           // This endpoint's authenticated retirement floor.
	copyParent *compactClosureReceipt // Authenticated mirror closure, only for source copy planning.
}

func (s *s3ReadSource) verifyCompactClosure(ctx context.Context, prefix string, c committedCatalog, owner v2part.PartID,
	binding v2part.Digest, mirror bool, input compactClosureInputs, held map[string]struct{}, verification floatPublicationVerification,
) (*compactClosureReceipt, error) {
	name := hex.EncodeToString(owner[:])
	if !c.root.CompactOnly || len(c.root.Owners) != 1 || c.root.Owners[0].Owner != name || c.pointer.Root == "" {
		return nil, ErrS3CatalogCoverage
	}
	generations := c.root.Owners[0].Generations
	r := &compactClosureReceipt{Version: 1, Binding: binding, Mirror: mirror, Root: c.pointer.Root, Catalog: c.root,
		Archive: make([]verifiedCompactArchive, len(generations))}
	usable := func(prior *compactClosureReceipt) bool {
		return prior != nil && prior.Binding == binding && prior.Mirror == mirror && c.root.follows(prior.Catalog)
	}
	if !usable(input.previous) {
		input.previous = nil
	}
	if !usable(input.checked) {
		input.checked = nil
	}
	if p := input.copiedFrom; p == nil || !mirror || p.Mirror || p.Binding != binding || p.Root != c.pointer.Root {
		input.copiedFrom = nil
	}
	var retained []catalogGeneration
	if floor := input.floor; floor.CompactOnly && len(floor.Owners) == 1 && floor.Owners[0].Owner == name {
		retained = floor.Owners[0].Generations
	}
	audit, _ := ctx.Value(compactClosureAuditKey{}).(compactClosureAudit)
	fullAudit := audit.hasGap(c.root.Owners[0])
	audited := func(g catalogGeneration) bool {
		return fullAudit || audit.intersects(g.First, g.Last)
	}
	expected := make(map[string]compactArchiveObject)
	if input.previous != nil && s.supportsCompactContentETags() {
		for _, g := range generations {
			_, committed := compactGenerationIndex(retained, g)
			requireBodies := verification == floatVerifyBodies && !committed
			checked, ok := compactClosureArchive(input.checked, g)
			_, retained := compactClosureArchive(input.copyParent, g)
			if retained || audited(g) || ok && (checked.Bodies || !requireBodies) {
				continue
			}
			if a, ok := compactClosureArchive(input.previous, g); ok && (a.Bodies || !requireBodies) {
				shard := catalogShard(prefix, name, g)
				for i, o := range a.Objects {
					if o.ContentETag != "" {
						expected[a.key(shard, i)] = o
					}
				}
			}
		}
	}
	scope := s3PublicationRoot + hex.EncodeToString([]byte(catalogShard(prefix, name, catalogGeneration{})))
	listed, err := s.listCompactArchiveObjects(ctx, scope, expected)
	if err != nil {
		return nil, err
	}
	// Overlap small generations while the source limits endpoint requests.
	// Join all workers before adding any keys to a copy hold.
	if err := openLocalParts(ctx, len(generations), func(ctx context.Context, i int) error {
		g := generations[i]
		var a verifiedCompactArchive
		var err error
		if archive, ok := compactClosureArchive(input.copyParent, g); ok {
			a = archive
		} else if audited(g) {
			prior, _ := compactClosureArchive(input.previous, g)
			authority := audit.authority
			if fullAudit {
				authority = compactCoverageAuthority{}
			}
			a, err = s.proveCompactArchive(ctx, prefix, name, g, authority, prior)
		} else {
			_, committed := compactGenerationIndex(retained, g)
			a, err = s.verifyCompactArchive(ctx, prefix, name, g, input, committed, verification, listed)
		}
		r.Archive[i] = a
		return err
	}); err != nil {
		return nil, err
	}
	if held != nil {
		held[catalogRoot+prefix+"/root/"+c.pointer.Root] = struct{}{}
		for i, g := range generations {
			shard := catalogShard(prefix, name, g)
			a := r.Archive[i]
			for j := range a.Objects {
				held[a.key(shard, j)] = struct{}{}
			}
		}
	}
	return r, ctx.Err()
}

func (s *s3ReadSource) verifyCompactArchive(ctx context.Context, prefix, name string, g catalogGeneration,
	input compactClosureInputs, committed bool, verification floatPublicationVerification, listed map[string]compactArchiveObject,
) (verifiedCompactArchive, error) {
	bodies := verification == floatVerifyBodies
	requireBodies := bodies && !committed
	if a, ok := compactClosureArchive(input.checked, g); ok && (a.Bodies || !requireBodies) {
		return a, nil
	}
	a, retained := compactClosureArchive(input.previous, g)
	if !retained || requireBodies && !a.Bodies {
		// The root pins the same structure in both buckets. The
		// destination still checks every object in its own namespace.
		a, retained = compactClosureArchive(input.copiedFrom, g)
		a.Coverage = nil
		a.updateContentETags(func(int, compactArchiveObject) string { return "" })
	}
	if retained && (a.Bodies || !requireBodies) {
		return a, s.checkCompactArchiveObjects(ctx, catalogShard(prefix, name, g), a, listed)
	}
	if committed && bodies {
		verification = floatVerifyRetainedArchive
	}
	a, err := s.readCompactArchive(ctx, prefix, name, g, verification)
	if prior, ok := compactClosureArchive(input.previous, g); ok {
		a.inheritContentETags(prior)
	}
	return a, err
}

// Verify one owner's eligible objects using lexically ordered pages. A
// failed or malformed walk delegates every check to the existing HEAD path.
func (s *s3ReadSource) listCompactArchiveObjects(ctx context.Context, prefix string, expected map[string]compactArchiveObject) (map[string]compactArchiveObject, error) {
	if len(expected) == 0 {
		return nil, nil
	}
	call, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	select {
	case s.slots <- struct{}{}:
	case <-call.Done():
		return nil, ctx.Err()
	}
	defer func() { <-s.slots }()
	pages := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{Bucket: &s.bucket, Prefix: &prefix})
	last, token := "", ""
	tokens := make(map[string]struct{})
	seen := make(map[string]types.Object)
	for range 128 { // Bound walks through unrelated objects in the same scope.
		page, err := pages.NextPage(call)
		if err != nil || page.IsTruncated == nil || page.KeyCount == nil || len(page.Contents) != int(*page.KeyCount) ||
			len(page.CommonPrefixes) != 0 || aws.ToString(page.ContinuationToken) != token {
			return nil, ctx.Err()
		}
		for _, obj := range page.Contents {
			key := aws.ToString(obj.Key)
			if key <= last || !strings.HasPrefix(key, prefix) || obj.Size == nil || *obj.Size < 0 {
				return nil, ctx.Err()
			}
			last = key
			if _, ok := expected[key]; ok {
				seen[key] = obj
			}
		}
		token = aws.ToString(page.NextContinuationToken)
		if !*page.IsTruncated && token == "" {
			break
		}
		if _, duplicate := tokens[token]; duplicate || token == "" || !*page.IsTruncated || len(page.Contents) == 0 {
			return nil, ctx.Err()
		}
		tokens[token] = struct{}{}
	}
	for key, want := range expected {
		obj, ok := seen[key]
		switch {
		case !ok && (token == "" || key <= last):
			return nil, fmt.Errorf("%w: missing object %q", ErrS3Incomplete, key)
		case !ok:
			delete(expected, key)
		case *obj.Size != want.Size:
			return nil, fmt.Errorf("%w: object length differs for %q", ErrS3Corrupt, key)
		case compactContentETag(aws.ToString(obj.ETag)) != want.ContentETag:
			delete(expected, key)
		}
	}
	return expected, nil
}

func (s *s3ReadSource) checkCompactArchiveObjects(ctx context.Context, shard string, a verifiedCompactArchive, listed map[string]compactArchiveObject) error {
	return openParts(ctx, len(a.Objects), cap(s.slots), func(ctx context.Context, i int) error {
		ref := a.Objects[i]
		key := a.key(shard, i)
		if _, ok := listed[key]; ok {
			return nil
		}
		return s.checkCompactArchiveObject(ctx, compactRecoveryObject{key, ref.Size, ref.Pin})
	})
}

func (s *s3ReadSource) checkCompactArchiveObject(ctx context.Context, object compactRecoveryObject) error {
	out, err := s.headObjectChecksum(ctx, object.key)
	if err != nil {
		return err
	}
	if out != nil {
		if out.ContentLength != nil && *out.ContentLength != object.size {
			return fmt.Errorf("%w: object length differs for %q", ErrS3Corrupt, object.key)
		}
		if digest, ok := fullObjectSHA256(out); ok {
			if digest != object.pin {
				return fmt.Errorf("%w: object checksum differs for %q", ErrS3Corrupt, object.key)
			}
			if out.ContentLength != nil {
				return nil
			}
		}
	}
	return s.verifyCompactRecoveryObject(ctx, object)
}

func fullObjectSHA256(out *s3.HeadObjectOutput) (v2part.Digest, bool) {
	if out.ChecksumType != "" && out.ChecksumType != types.ChecksumTypeFullObject {
		return v2part.Digest{}, false
	}
	sum := aws.ToString(out.ChecksumSHA256)
	if len(sum) != base64.StdEncoding.EncodedLen(sha256.Size) {
		return v2part.Digest{}, false
	}
	var decoded [sha256.Size + 1]byte // DecodedLen also allows the final padding byte.
	n, err := base64.StdEncoding.Strict().Decode(decoded[:], []byte(sum))
	if err != nil || n != sha256.Size {
		return v2part.Digest{}, false
	}
	return v2part.Digest(decoded[:sha256.Size]), true
}

func (s *s3ReadSource) readCompactArchive(ctx context.Context, prefix, name string, g catalogGeneration,
	verification floatPublicationVerification,
) (verifiedCompactArchive, error) {
	pin := mustCatalogPin(g.Manifest)
	shard := catalogShard(prefix, name, g)
	a := verifiedCompactArchive{Bodies: verification == floatVerifyBodies}
	blocks, err := s.openFloatPublicationWithVerification(ctx, shard, pin, name, g.First, g.Last, floatArchiveStream, false, verification, &a.Objects)
	if err != nil {
		return verifiedCompactArchive{}, err
	}
	if !slices.Equal(catalogTenants(blocks), g.Tenants) {
		err = fmt.Errorf("%w: catalog tenant bounds differ from %q", ErrS3Corrupt, shard)
	}
	if reads, ok := ctx.Value(compactCoverageReadsKey{}).(*sync.Map); ok && len(blocks) != 0 {
		coverage := &compactArchiveCoverage{MaxMS: compactExpiryMaxMS(blocks), ETags: make([]string, len(a.Objects))}
		for i := range a.Objects {
			if tag, found := reads.Load(a.key(shard, i)); found {
				coverage.ETags[i] = tag.(string)
			}
		}
		a.Coverage = coverage
	}
	return a, errors.Join(err, closeCatalogBlocks(blocks))
}

func (m *compactProofReclaimer) verifyClosure(ctx context.Context, c committedCatalog, owner v2part.PartID, mirror bool,
	held map[string]struct{}, verification floatPublicationVerification, floor queryCatalog,
) (*compactClosureReceipt, error) {
	cache, source, prefix := &m.primaryClosure, m.publisher.catalogReadback(), m.prefix
	if mirror {
		cache, source, prefix = &m.mirrorClosure, m.destination, m.copyPrefix
	}
	input := compactClosureInputs{previous: cache.latest.Load(), floor: floor}
	r, err := source.verifyCompactClosure(ctx, prefix, c, owner, m.binding, mirror, input, held, verification)
	if err != nil {
		return nil, err
	}
	cache.store(r)
	return r, nil
}

// A verified publication can extend the structural receipt without probing
// retained objects. They will be checked when a caller uses the receipt.
func (m *compactProofReclaimer) rememberPublishedArchive(c committedCatalog, last uint64, a verifiedCompactArchive) {
	if len(c.root.Owners) != 1 {
		return
	}
	cache := &m.primaryClosure
	old := cache.latest.Load()
	if old != nil && !c.root.follows(old.Catalog) {
		return
	}
	generations := c.root.Owners[0].Generations
	r := &compactClosureReceipt{Version: 1, Binding: m.binding, Root: c.pointer.Root, Catalog: c.root,
		Archive: make([]verifiedCompactArchive, len(generations))}
	for i, g := range generations {
		if g.Last == last {
			r.Archive[i] = a
		} else if retained, ok := compactClosureArchive(old, g); ok {
			r.Archive[i] = retained
		} else {
			return
		}
	}
	cache.store(r)
}
