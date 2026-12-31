package prompart

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const catalogRoot = "prom-query-catalog-v1/"

type catalogTenant struct {
	Tenant string
	MinMS  int64 // Inclusive actual sample bounds.
	MaxMS  int64
}

type catalogGeneration struct {
	First       uint64
	Last        uint64
	Precedence  uint64 // Position relative to loose seals and other generations.
	Revision    uint64 // A replacement of this exact range increments the revision.
	Manifest    string // SHA-256 of the existing query manifest.
	Seal        bool   `json:",omitempty"` // Preserve the canonical seal query layout.
	Tenants     []catalogTenant
	Recovery    string `json:",omitempty"` // Pins the original seal recovery and retirement inventory.
	SourceProof string `json:",omitempty"` // Compact archive's ordered canonical seal boundaries and pins.
}

type catalogFloor struct {
	Owner            string
	LooseAfter       uint64 // Exclusive start boundary for listing loose seal slots.
	RetainedBeforeMS int64  `json:",omitempty"`
}

type catalogOwner struct {
	catalogFloor
	Generations  []catalogGeneration
	Omitted      []compactOmission    `json:",omitempty"`
	SealedEnds   map[string]int64     `json:",omitempty"`
	Replacements []catalogReplacement `json:",omitempty"`
}

type queryCatalog struct {
	Seals       string // The legacy seal publication prefix this root covers.
	Owners      []catalogOwner
	CompactOnly bool `json:",omitempty"`
}

type catalogPointer struct {
	Root   string
	Floors []catalogFloor
}

func catalogDigest(text string) (pin v2part.Digest, ok bool) {
	if len(text) != hex.EncodedLen(len(pin)) {
		return pin, false
	}
	n, err := hex.Decode(pin[:], []byte(text))
	return pin, n == len(pin) && err == nil && pin != (v2part.Digest{}) &&
		hex.EncodeToString(pin[:]) == text
}

func catalogJSON[T any](raw []byte, out *T) error {
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("%w: catalog JSON: %w", ErrS3Corrupt, err)
	}
	canonical, err := json.Marshal(out)
	if err != nil || !bytes.Equal(raw, canonical) {
		return fmt.Errorf("%w: noncanonical catalog JSON", ErrS3Corrupt)
	}
	return nil
}

func (c queryCatalog) validate() error {
	if !validBlockUploadsPrefix(c.Seals) || len(c.Owners) == 0 {
		return fmt.Errorf("%w: invalid catalog scope", ErrS3Corrupt)
	}
	var previousOwner string
	for _, owner := range c.Owners {
		if owner.Owner <= previousOwner || !validPublicationKey(owner.Owner, sealSequence(1), true) ||
			owner.LooseAfter == 0 || owner.LooseAfter == math.MaxUint64 || owner.RetainedBeforeMS < 0 ||
			!c.CompactOnly && (len(owner.Omitted) != 0 || len(owner.SealedEnds) != 0 || len(owner.Replacements) != 0) {
			return fmt.Errorf("%w: invalid catalog owner or boundary", ErrS3Corrupt)
		}
		previousOwner = owner.Owner
		for _, replacement := range owner.Replacements {
			if replacement.Merged.Last > owner.LooseAfter || !replacement.valid() {
				return fmt.Errorf("%w: invalid catalog replacement", ErrS3Corrupt)
			}
		}
		var last uint64
		for _, g := range owner.Generations {
			_, ok := catalogDigest(g.Manifest)
			if !ok || g.First <= last || owner.RetainedBeforeMS == 0 && g.First != last+1 ||
				g.Last < g.First || g.Last > owner.LooseAfter ||
				g.Precedence != g.Last || g.Revision == 0 ||
				c.CompactOnly && (g.Seal || g.Recovery != "" || g.Revision != 1) {
				return fmt.Errorf("%w: invalid catalog generation range", ErrS3Corrupt)
			}
			if g.SourceProof != "" && (!c.CompactOnly || !validRetentionDigest(g.SourceProof)) {
				return fmt.Errorf("%w: invalid compact archive source pin", ErrS3Corrupt)
			}
			if g.Recovery != "" {
				if _, ok := catalogDigest(g.Recovery); !ok {
					return fmt.Errorf("%w: invalid seal recovery inventory pin", ErrS3Corrupt)
				}
			}
			last = g.Last
			var previousTenant string
			for _, tenant := range g.Tenants {
				if tenant.Tenant <= previousTenant || tenant.MinMS > tenant.MaxMS {
					return fmt.Errorf("%w: invalid catalog tenant bounds", ErrS3Corrupt)
				}
				previousTenant = tenant.Tenant
			}
		}
		if owner.RetainedBeforeMS == 0 && last != owner.LooseAfter || c.CompactOnly && !owner.validCompactCoverage() {
			return fmt.Errorf("%w: catalog does not cover its loose boundary", ErrS3Corrupt)
		}
	}
	return nil
}

func (c queryCatalog) owner(name string) (int, bool) {
	return slices.BinarySearchFunc(c.Owners, name, func(o catalogOwner, name string) int {
		return cmp.Compare(o.Owner, name)
	})
}

func (c queryCatalog) floors() []catalogFloor {
	floors := make([]catalogFloor, len(c.Owners))
	for i, owner := range c.Owners {
		floors[i] = owner.catalogFloor
	}
	return floors
}

// A successor can append coverage, replace an exact range, or expire whole
// generations. A gap in already committed coverage cannot be republished.
// A reader that has seen a root refuses rollback, including a reused revision.
func (c queryCatalog) follows(previous queryCatalog) bool {
	if previous.Seals != "" && (c.Seals != previous.Seals || c.CompactOnly != previous.CompactOnly) {
		return false
	}
	for _, old := range previous.Owners {
		i, found := c.owner(old.Owner)
		if !found {
			return false
		}
		next := c.Owners[i]
		if next.LooseAfter < old.LooseAfter || next.RetainedBeforeMS < old.RetainedBeforeMS ||
			c.CompactOnly && !next.preservesOmissions(old) {
			return false
		}
		known := len(old.Replacements)
		if len(next.Replacements) < known || !slices.EqualFunc(next.Replacements[:known], old.Replacements, sameCatalogReplacement) {
			return false
		}
		for _, replacement := range next.Replacements[known:] {
			var ok bool
			if old, ok = old.applyReplacement(replacement); !ok {
				return false
			}
		}
		j := 0
		for _, before := range old.Generations {
			if j == len(next.Generations) || next.Generations[j].First > before.First {
				if !before.expiresBefore(next.RetainedBeforeMS) || c.CompactOnly && !next.omitsGeneration(before) {
					return false
				}
				continue
			}
			after := next.Generations[j]
			j++
			if after.First != before.First || after.Last != before.Last || after.Revision < before.Revision ||
				after.Revision == before.Revision && (after.Manifest != before.Manifest ||
					after.Seal != before.Seal || after.SourceProof != before.SourceProof ||
					!slices.Equal(after.Tenants, before.Tenants)) {
				return false
			}
		}
		if j < len(next.Generations) && next.Generations[j].First <= old.LooseAfter {
			return false
		}
	}
	return true
}

func (g catalogGeneration) expiresBefore(beforeMS int64) bool {
	return beforeMS > 0 && g.Revision == 1 && !slices.ContainsFunc(g.Tenants, func(t catalogTenant) bool {
		return t.MaxMS >= beforeMS
	})
}

func (o catalogOwner) generation(last uint64) (catalogGeneration, bool) {
	i, found := slices.BinarySearchFunc(o.Generations, last, func(g catalogGeneration, last uint64) int {
		return cmp.Compare(g.Last, last)
	})
	if !found {
		return catalogGeneration{}, false
	}
	return o.Generations[i], true
}

func readCatalogPointer(ctx context.Context, s *s3ReadSource, prefix string) (catalogPointer, string, []byte, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	key := catalogRoot + prefix + "/current"
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)})
	if err != nil {
		var response *smithyhttp.ResponseError
		if errors.As(err, &response) && response.HTTPStatusCode() == http.StatusNotFound {
			return catalogPointer{}, "", nil, fmt.Errorf("%w: %s", ErrS3Incomplete, key)
		}
		return catalogPointer{}, "", nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(out.Body, maxInventoryBytes+1))
	if err = errors.Join(err, out.Body.Close()); err != nil {
		return catalogPointer{}, "", nil, err
	}
	var pointer catalogPointer
	if len(raw) > maxInventoryBytes || aws.ToString(out.ETag) == "" {
		return catalogPointer{}, "", nil, fmt.Errorf("%w: invalid catalog pointer metadata", ErrS3Corrupt)
	}
	if err := catalogJSON(raw, &pointer); err != nil {
		return catalogPointer{}, "", nil, err
	}
	return pointer, *out.ETag, raw, nil
}

func (s *s3ReadSource) readCatalog(ctx context.Context, prefix string, pointer catalogPointer) (queryCatalog, error) {
	catalog, err := s.readCatalogRoot(ctx, prefix, pointer.Root)
	if err != nil {
		return queryCatalog{}, err
	}
	if !slices.Equal(pointer.Floors, catalog.floors()) {
		return queryCatalog{}, fmt.Errorf("%w: catalog and pointer boundaries differ", ErrS3Corrupt)
	}
	return catalog, nil
}

func (s *s3ReadSource) readCatalogRoot(ctx context.Context, prefix, root string) (queryCatalog, error) {
	pin, ok := catalogDigest(root)
	if !ok {
		return queryCatalog{}, fmt.Errorf("%w: invalid catalog root pin", ErrS3Corrupt)
	}
	raw, err := s.readPinned(ctx, pin, catalogRoot+prefix+"/root/"+root, pin, maxInventoryBytes)
	if err != nil {
		return queryCatalog{}, err
	}
	var catalog queryCatalog
	if err := catalogJSON(raw, &catalog); err != nil {
		return queryCatalog{}, err
	}
	return catalog, catalog.validate()
}

func catalogShard(prefix, owner string, g catalogGeneration) string {
	return catalogRoot + prefix + "/generation/" + owner + "/" + g.Manifest
}

func (s *s3ReadSource) openCatalogGeneration(ctx context.Context, prefix, owner string, g catalogGeneration) ([]sealedBlock, error) {
	return s.openCatalogGenerationVerified(ctx, prefix, owner, g, floatVerifyBodies)
}

func (s *s3ReadSource) openCatalogGenerationVerified(ctx context.Context, prefix, owner string, g catalogGeneration,
	verification floatPublicationVerification,
) ([]sealedBlock, error) {
	pin, _ := catalogDigest(g.Manifest)
	shard := catalogShard(prefix, owner, g)
	blocks, err := s.openFloatPublicationWithVerification(ctx, shard, pin, owner, g.First, g.Last, g.stream(), false, verification, nil)
	if err != nil {
		return nil, err
	}
	if !slices.Equal(catalogTenants(blocks), g.Tenants) {
		return nil, errors.Join(fmt.Errorf("%w: catalog tenant bounds differ from %q", ErrS3Corrupt, shard), closeCatalogBlocks(blocks))
	}
	return blocks, nil
}

func (g catalogGeneration) stream() string {
	if g.Seal {
		return floatIntakeStream
	}
	return floatArchiveStream
}

func catalogTenants(blocks []sealedBlock) []catalogTenant {
	bounds := make(map[string]catalogTenant)
	for _, b := range blocks {
		d := b.parts[0].desc
		t, found := bounds[d.Tenant]
		if !found {
			t = catalogTenant{Tenant: d.Tenant, MinMS: d.MinMS, MaxMS: d.MaxMS}
		}
		t.MinMS, t.MaxMS = min(t.MinMS, d.MinMS), max(t.MaxMS, d.MaxMS)
		bounds[d.Tenant] = t
	}
	return sortedCatalogTenants(bounds)
}

func sortedCatalogTenants(bounds map[string]catalogTenant) []catalogTenant {
	tenants := make([]catalogTenant, 0, len(bounds))
	for _, tenant := range bounds {
		tenants = append(tenants, tenant)
	}
	slices.SortFunc(tenants, func(a, b catalogTenant) int { return cmp.Compare(a.Tenant, b.Tenant) })
	return tenants
}

func closeCatalogBlocks(blocks []sealedBlock) error {
	var err error
	for _, b := range blocks {
		err = errors.Join(err, b.close())
	}
	return err
}

func catalogRootBytes(c queryCatalog) ([]byte, v2part.Digest, error) {
	if err := c.validate(); err != nil {
		return nil, v2part.Digest{}, err
	}
	raw, err := json.Marshal(c)
	if len(raw) > maxInventoryBytes {
		err = fmt.Errorf("%w: catalog root exceeds size limit", ErrS3Corrupt)
	}
	return raw, sha256.Sum256(raw), err
}
