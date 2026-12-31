package v2core

import (
	"bytes"
	"context"
	"errors"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/partsformat"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func (s *OpenedRollupParts) mountedSnapshotForNames(ctx context.Context, snapshot *pebble.Snapshot, names []string, cache *RollupReadCache) (_ *RollupSnapshot, err error) {
	out := &RollupSnapshot{
		hasCopied: true, hasMounted: true, copiedLSMOnly: len(s.byIdentity) == 0,
		snapshot: snapshot, directory: s.directory, cache: cache, identities: s.identities,
		parts: map[string]*readPart{}, metrics: make(map[string]*snapshotMetric, len(names)),
		moves: map[*snapshotMetric]*snapshotMove{}, partOverrides: map[*snapshotMetric][]*readPartMetric{},
		sourceIdentities: map[partOrigin]*PolicyCatalog{},
	}
	it, err := snapshot.NewIter(nil)
	if err != nil {
		return nil, err
	}
	cursor := newHeaderCursor(it, nil)
	defer func() { err = errors.Join(err, cursor.Close()) }()
	var definition []byte
	add := func(key v2part.Key, meta RollupMetadata, slim bool, mount *partImport, local *openedRollupPart) error {
		scope, err := partScopeKey(key)
		if err != nil {
			return err
		}
		id := string(scope)
		p := out.parts[id]
		if p == nil {
			p = &readPart{id: id, key: key, origin: mount.origin(), imported: mount}
			p.key.Metric, p.key.Local = "", 0
			if local != nil {
				p.descriptor, p.young = local.descriptor, local.young
			}
			out.parts[id] = p
		}
		if slim {
			definition, err = appendRollupDefinition(definition[:0], key.Metric, key.Group, meta.Frontier.Policy)
			if err != nil {
				return err
			}
			meta.Policy = definition
		}
		state, err := out.copiedMetric(p, key, meta, nil)
		if err != nil {
			return err
		}
		return out.addCopiedMetric(string(key.Metric), &readPartMetric{part: p, readMetricState: state})
	}
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(name) == 0 || len(name) > partsformat.MaxNameBytes || out.metrics[name] != nil {
			continue
		}
		metric := v2part.ID(name)
		shard := v2part.Route(metric)
		for _, mount := range s.mountRoutes[shard] {
			scope := mount.Descriptor.Scope
			key := v2part.Key{Group: scope.Group, Part: scope.Part, Partition: scope.Partition, VShard: shard, Metric: metric, Archive: v2part.MetadataArchive}
			encoded, err := v2part.Encode(key)
			if err != nil {
				return nil, err
			}
			if !cursor.SeekGE(encoded) || !bytes.Equal(cursor.Key(), encoded) {
				if err = cursor.Error(); err != nil {
					return nil, err
				}
				continue
			}
			meta, slim, err := decodeRollupMetadataHeader(cursor.Value())
			if err != nil {
				return nil, err
			}
			if err := add(key, meta, slim, mount, nil); err != nil {
				return nil, err
			}
		}
		ids := metricIDs{dict: s.identities.partDict()}
		for _, local := range s.routes[shard] {
			d := local.descriptor
			key := v2part.Key{Group: d.Scope.Group, Part: d.Scope.Part, Partition: d.Scope.Partition, VShard: shard, ByID: descriptorByID(*d)}
			key, ok, err := ids.key(key, metric)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
			meta, slim, found, err := s.partMetadata(ctx, local, key)
			if err != nil {
				return nil, err
			}
			if found {
				key.Metric = metric
				if err := add(key, meta, slim, nil, local); err != nil {
					return nil, err
				}
			}
		}
	}
	return out, ctx.Err()
}
