package v2core

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/partsformat"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// scanCatalogNames is the metadata name-listing oracle for name-keyed fixtures.
func scanCatalogNames(ctx context.Context, snapshot *pebble.Snapshot, visit func(string) error) error {
	// Both key generations: GCI2 sorts just before GCP3, nothing between.
	it, err := newArchiveIter(ctx, snapshot, &pebble.IterOptions{LowerBound: idKeyMagic, UpperBound: partsformat.PrefixEnd(partKeyMagic)})
	if err != nil {
		return err
	}
	defer it.Close()
	var names keyNames
	for it.First(); it.Valid(); it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		var key partsformat.Key
		if partsformat.IsIDKey(it.Key()) {
			key, err = v2part.DecodeKey(it.Key())
			if err == nil && key.Archive == rollupMetadataArchive {
				err = names.resolve(&key)
			}
		} else {
			key, err = partsformat.Decode(it.Key())
		}
		if err != nil {
			return err
		}
		if key.Archive != rollupMetadataArchive {
			continue
		}
		meta, err := DecodeRollupMetadata(key.Metric, key.Group, it.Value())
		if err != nil {
			return err
		}
		var policy RollupPolicy
		if err := json.Unmarshal(meta.Policy, &policy); err != nil {
			return err
		}
		if key.Ordinal != 0 || key.BlockStart != 0 || (meta.Version < 1 || meta.Version > 4) || meta.ID == 0 || meta.Frontier.Order == 0 || policy.Name != key.Metric || policy.Group != key.Group {
			return errors.New("v2 index: invalid core catalog metadata")
		}
		if err := visit(string(policy.Name)); err != nil {
			return err
		}
	}
	return it.Error()
}

func TestScanCatalogNames(t *testing.T) {
	db, err := pebble.Open(t.TempDir(), &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	name := partsformat.ID("service.cpu")
	policy, _ := json.Marshal(RollupPolicy{Name: name, Group: "test"})
	meta, _ := json.Marshal(RollupMetadata{Version: 1, ID: 1, Policy: policy, Frontier: sealrollup.Frontier{Order: 1}})
	key := partsformat.Key{Group: "test", VShard: partsformat.Route(name), Metric: name, Archive: rollupMetadataArchive}
	encoded, err := partsformat.Encode(key)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Set(encoded, meta, pebble.Sync); err != nil {
		t.Fatal(err)
	}
	// Deliberately undecodable archive data: discovery must never decode it.
	key.Archive = 0
	raw, _ := partsformat.Encode(key)
	if err := db.Set(raw, []byte("not an archive record"), pebble.Sync); err != nil {
		t.Fatal(err)
	}
	snapshot := db.NewSnapshot()
	defer snapshot.Close()
	var names []string
	if err := scanCatalogNames(context.Background(), snapshot, func(name string) error { names = append(names, name); return nil }); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(names, []string{"service.cpu"}) {
		t.Fatal(names)
	}
	sentinel := errors.New("visitor stopped")
	if err := scanCatalogNames(context.Background(), snapshot, func(string) error { return sentinel }); !errors.Is(err, sentinel) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := scanCatalogNames(ctx, snapshot, func(string) error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := db.Set(encoded, []byte("invalid metadata"), pebble.Sync); err != nil {
		t.Fatal(err)
	}
	corrupt := db.NewSnapshot()
	defer corrupt.Close()
	if err := scanCatalogNames(context.Background(), corrupt, func(string) error { return nil }); err == nil {
		t.Fatal("corrupt metadata accepted")
	}
}
