package prompart

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"maps"
	"os"
	"slices"

	"github.com/go-graphite/go-carbon/internal/v2part"
)

const compactPublishHoldPrefix = "compact-publish-"

// Pin the staged content addresses and their canonical inputs before any
// upload. A failed attempt remains protected and can resume under the same ID.
func (p *S3BlockPublisher) holdCompactPublication(ctx context.Context, prefix, shard string, pin v2part.Digest,
	catalog queryCatalog, root *os.Root, m floatSealManifest, receipt catalogStateReceipt,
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
	for _, end := range m.VerifiedArchive.SealEnds {
		held[p.sealKey(m.Source.Incarnation, end)] = struct{}{}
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
	if old.Kind != "" && (old.Kind != catalogHoldPendingPublish || !slices.Equal(keys, old.Keys)) {
		return ErrS3CatalogCoverage
	}
	return s.installCatalogHold(ctx, prefix, p.prefix, name, catalogHold{Kind: catalogHoldPendingPublish, Keys: keys}, receipt)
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
	} else if err := s.checkCompactArchiveObjects(ctx, catalogShard(prefix, owner, published), *verified); err != nil {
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
