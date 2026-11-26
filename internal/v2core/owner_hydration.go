package v2core

import (
	"errors"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/v2dict"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// ensureHydrated gates discovery, publication, seals and background maintenance.
// Exact immutable reads validate their own rows. Recovery only reconstructs RAM;
// a kill can repeat it from parts.
func (o *coreOwner) ensureHydrated() error {
	o.hydrateOnce.Do(func() {
		if o.hydrate != nil {
			o.hydrateErr = o.hydrate()
			if o.hydrateErr != nil {
				o.failure.CompareAndSwap(nil, &coreFailure{err: o.hydrateErr})
			}
		}
		if o.hydrateErr == nil {
			o.hydrated.Store(true)
		}
	})
	return o.hydrateErr
}

// deferOwnerRollups checks only descriptor/namespace metadata. Copied, mixed
// name-keyed and legacy stores retain their eager validation/adoption path.
// ID-keyed owners reuse the existing dictionary when their first demand arrives.
// covered reports that the dictionary holds every name of the owner (no
// copied, legacy or name-keyed part), so discovery may list it from there.
func deferOwnerRollups(db *pebble.DB, dict *v2dict.Dict) (lazy, covered bool, err error) {
	if dict == nil {
		return false, false, nil
	}
	snap := db.NewSnapshot()
	defer snap.Close()
	copied, err := snapshotHasCopiedParts(snap)
	if err != nil || copied {
		return false, false, err
	}
	legacy, err := snapshotHasLegacyRows(snap)
	if err != nil || legacy {
		return false, false, err
	}
	it, err := snap.NewIter(&pebble.IterOptions{LowerBound: sealedPartPrefix, UpperBound: v2part.PrefixEnd(sealedPartPrefix)})
	if err != nil {
		return false, false, err
	}
	found, eligible := false, true
	for ok := it.First(); ok; ok = it.Next() {
		d, e := v2part.ParseDescriptor(it.Value())
		if e != nil {
			return false, false, errors.Join(e, it.Close())
		}
		found = true
		eligible = eligible && descriptorByID(d)
	}
	return found && eligible, eligible, errors.Join(it.Error(), it.Close())
}

// DiscoveryDictionary returns the store dictionary when it lists every name
// the owners hold, else nil (no dictionary, or an owner holds copied, legacy
// or name-keyed parts): then only the parts can list the names. A dictionary
// name reaches the log before any L0 run carries its points and is synced
// before any seal does (AdmitNames), and is deleted once its expiry is
// durable (dictDeleteExpired, recover).
func (e *coreEngine) DiscoveryDictionary() *v2dict.Dict {
	for _, o := range e.owners {
		if o == nil || !o.dictCovered {
			return nil
		}
	}
	return e.identities.partDict()
}

// hydrateForMaintenance admits one background recovery per engine. Busy owners
// retry on their next maintenance tick; request, publication and seal fences do
// not queue behind unrelated background owners.
func (o *coreOwner) hydrateForMaintenance() (bool, error) {
	if gate := o.backgroundHydration; gate != nil {
		if !gate.TryLock() {
			return false, nil
		}
		defer gate.Unlock()
	}
	return true, o.ensureHydrated()
}
