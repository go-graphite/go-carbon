package prompart

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const compactPublishHoldPrefix = "compact-publish-"

// Pin the staged content addresses and their canonical inputs before any
// upload. A failed attempt remains protected and can resume under the same ID.
func (p *S3BlockPublisher) holdCompactPublication(ctx context.Context, prefix, shard string, pin v2part.Digest,
	catalog queryCatalog, root *os.Root, m floatSealManifest, receipt catalogStateReceipt, replacement *catalogReplacement,
) error {
	s := p.catalogReadback()
	if err := s.verifyManagedCompactRoot(ctx, prefix, receipt.state, catalog, true); err != nil {
		return err
	}
	proof := receipt.state.Compact
	if batch := proof.Expiry; batch != nil && proof.Base.Catalog.Root == mustCatalogPin(batch.Before) {
		return ErrS3CatalogCoverage
	}
	held := map[string]struct{}{s3ObjectKey(shard, "manifest", pin): {}}
	if m.VerifiedArchive != nil {
		for _, end := range m.VerifiedArchive.SealEnds {
			held[p.sealKey(m.Source.Incarnation, end)] = struct{}{}
		}
	}
	for _, name := range m.Parts {
		part, err := root.OpenRoot(name)
		if err != nil {
			return err
		}
		raw, err := readInventoryFile(part, descriptorName, maxDescriptorBytes)
		if err := errors.Join(err, part.Close()); err != nil {
			return err
		}
		digest, _ := catalogDigest(name)
		d, err := readPartDescriptor(bytes.NewReader(raw), digest)
		if err != nil {
			return err
		}
		held[s3ObjectKey(shard, "descriptor", digest)] = struct{}{}
		held[s3ObjectKey(shard, "data", d.Files[0].SHA256)] = struct{}{}
		held[s3ObjectKey(shard, "index", d.Files[1].SHA256)] = struct{}{}
		for _, entry := range [...]struct {
			kind string
			ref  blob
		}{{"membership", m.Membership[name]}, {"late", m.LateObjects[name]}} {
			if entry.ref != (blob{}) {
				held[s3ObjectKey(shard, entry.kind, entry.ref.SHA256)] = struct{}{}
			}
		}
	}
	name := compactPublishHoldPrefix + hex.EncodeToString(pin[:])
	keys := slices.Sorted(maps.Keys(held))
	old := receipt.state.Holds[name]
	if old.Kind != "" && (old.Kind != catalogHoldPendingPublish || !slices.Equal(keys, old.Keys) ||
		(old.Replacement == nil) != (replacement == nil) || replacement != nil && !sameCatalogReplacement(*old.Replacement, *replacement)) {
		return ErrS3CatalogCoverage
	}
	return s.installCatalogHold(ctx, prefix, p.prefix, name, catalogHold{Kind: catalogHoldPendingPublish, Keys: keys, Replacement: replacement}, receipt)
}

func (p *S3BlockPublisher) finishCompactPublication(ctx context.Context, prefix, owner string, g catalogGeneration,
	verified *verifiedCompactArchive,
) error {
	s := p.catalogReadback()
	receipt, err := s.readCatalogState(ctx, prefix)
	if err != nil {
		return err
	}
	name := compactPublishHoldPrefix + g.Manifest
	if receipt.state.Holds[name].Kind != catalogHoldPendingPublish {
		return nil
	}
	current, err := s.committedCatalogMode(ctx, prefix, p.prefix, true)
	if err != nil {
		return err
	}
	i, ok := current.root.owner(owner)
	if !ok {
		return ErrS3CatalogCoverage
	}
	published, ok := current.root.Owners[i].generation(g.Last)
	if !ok || published.First != g.First || published.Manifest != g.Manifest ||
		verified != nil && !slices.Equal(published.Tenants, g.Tenants) {
		return ErrS3CatalogCoverage
	}
	if verified == nil {
		a, err := s.readCompactArchive(ctx, prefix, owner, published, floatVerifyBodies)
		if err != nil {
			return err
		}
		verified = &a
	} else if err := s.checkCompactArchiveObjects(ctx, catalogShard(prefix, owner, published), *verified, nil); err != nil {
		return err
	}
	if err := s.catalogStillCurrent(ctx, prefix, current); err != nil {
		return err
	}
	if err := s.installCatalogHold(ctx, prefix, p.prefix, name, catalogHold{}, receipt); err != nil {
		return err
	}
	if p.reclaim != nil && p.reclaim.compact != nil && p.reclaim.compact.prefix == prefix {
		p.reclaim.compact.rememberPublishedArchive(current, published.Last, *verified)
	}
	return nil
}

// Only general-purpose AWS buckets have the required LIST ordering and
// single-write content MD5 contract. Custom endpoints keep checksum checks.
func (s *s3ReadSource) supportsCompactContentETags() bool {
	return supportsOrderedS3List(s.client, s.bucket)
}

func supportsOrderedS3List(client *s3.Client, bucket string) bool {
	o := client.Options()
	return (o.BaseEndpoint == nil || *o.BaseEndpoint == "https://s3."+o.Region+".amazonaws.com") &&
		!strings.ContainsAny(bucket, ":/") && !strings.HasSuffix(bucket, "--x-s3") &&
		!strings.HasSuffix(bucket, "-s3alias") && !strings.HasSuffix(bucket, "--ol-s3") && !strings.HasSuffix(bucket, ".mrap")
}

func validCompactContentETag(tag string) bool {
	return len(tag) == 32 && strings.Trim(tag, "0123456789abcdef") == ""
}

func compactContentETag(tag string) string {
	if len(tag) == 34 && tag[0] == '"' && tag[33] == '"' {
		tag = tag[1:33]
	}
	if validCompactContentETag(tag) {
		return tag
	}
	return ""
}

type compactWriteTagsKey struct{}
type compactWriteTags struct{ sync.Map } // Exact object key to validated content ETag.

func (tags *compactWriteTags) record(key string, etag, checksum *string, kind types.ChecksumType, sse types.ServerSideEncryption, otherEncryption bool) {
	tag := compactContentETag(aws.ToString(etag))
	if tag == "" || otherEncryption || sse != "" && sse != types.ServerSideEncryptionAes256 ||
		kind != "" && kind != types.ChecksumTypeFullObject {
		return
	}
	pin, ok := catalogDigest(key[strings.LastIndexByte(key, '/')+1:])
	if ok && aws.ToString(checksum) == base64.StdEncoding.EncodeToString(pin[:]) {
		tags.Store(key, tag)
	}
}

func (tags *compactWriteTags) attach(shard string, a *verifiedCompactArchive) {
	a.updateContentETags(func(i int, o compactArchiveObject) string {
		if tag, ok := tags.Load(a.key(shard, i)); ok {
			return tag.(string)
		}
		return o.ContentETag
	})
}

func (a *verifiedCompactArchive) inheritContentETags(prior verifiedCompactArchive) {
	a.updateContentETags(func(i int, o compactArchiveObject) string {
		if o.ContentETag == "" && i < len(prior.Objects) {
			if p := prior.Objects[i]; p.Pin == o.Pin && p.Size == o.Size {
				return p.ContentETag
			}
		}
		return o.ContentETag
	})
}

func (a *verifiedCompactArchive) updateContentETags(update func(int, compactArchiveObject) string) {
	cloned := false
	for i, o := range a.Objects {
		if tag := update(i, o); tag != o.ContentETag {
			if !cloned {
				a.Objects = slices.Clone(a.Objects)
				cloned = true
			}
			a.Objects[i].ContentETag = tag
		}
	}
}
