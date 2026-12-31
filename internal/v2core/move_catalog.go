package v2core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// Move precedence belongs to the receiving catalog, never the immutable bytes.
// Unmarked original parts retain the existing single-owner live semantics.
const (
	CopiedPart uint8 = iota
	LivePart
	hiddenPart
)

var movePartPrefix = []byte{255, 'V', '2', 'M', 0}

type partImport struct {
	BaseOrder  uint64 `json:",omitempty"`
	Version    int
	Origin     partOrigin
	Descriptor v2part.Descriptor
	Dictionary *MoveDictionary `json:",omitempty"`
	Pending    bool            `json:",omitempty"`
	Owner      int             `json:",omitempty"`
	Owners     int             `json:",omitempty"`
	Mount      string          `json:",omitempty"`
}

type partOrigin struct {
	Class       uint8
	Incarnation v2part.PartID
	Stream      string
}

func partScopeKey(k v2part.Key) ([]byte, error) {
	prefix, err := scopePrefix(k.Group, k.VShard, k.Partition, k.ByID)
	if err != nil {
		return nil, err
	}
	return append(prefix, k.Part[:]...), nil
}

func moveCatalogKey(k v2part.Key) ([]byte, error) {
	k.ByID = false // The binding is independent of the record key generation.
	k.VShard = 0   // Dense files span vshards; precedence binds the whole immutable part.
	scope, err := partScopeKey(k)
	if err != nil {
		return nil, err
	}
	return append(bytes.Clone(movePartPrefix), scope...), nil
}

func readPartOrigin(snapshot *pebble.Snapshot, k v2part.Key) (partOrigin, error) {
	binding, err := readPartImport(snapshot, k)
	return binding.origin(), err
}

func (b *partImport) origin() partOrigin {
	if b == nil {
		return partOrigin{Class: LivePart}
	}
	origin := b.Origin
	if b.Pending {
		origin.Class = hiddenPart
	}
	return origin
}

func readPartImport(snapshot *pebble.Snapshot, k v2part.Key) (*partImport, error) {
	key, err := moveCatalogKey(k)
	if err != nil {
		return nil, err
	}
	b, closer, err := snapshot.Get(key)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer closer.Close()
	var binding partImport
	if err = json.Unmarshal(b, &binding); err != nil {
		return nil, err
	}
	origin := binding.Origin
	if binding.Version != 1 || binding.Descriptor.Validate() != nil || binding.Dictionary.validate(binding.Descriptor) != nil {
		return nil, errors.New("invalid copied part binding")
	}
	if binding.Descriptor.Scope.Group != k.Group || binding.Descriptor.Scope.Partition != k.Partition || binding.Descriptor.Scope.Part != k.Part {
		return nil, errors.New("copied part scope mismatch")
	}
	if origin.Class != CopiedPart || origin.Incarnation == (v2part.PartID{}) || origin.Stream == "" || origin.Incarnation != binding.Descriptor.Source.Incarnation || origin.Stream != binding.Descriptor.Source.Stream {
		return nil, errors.New("invalid copied-part precedence")
	}
	if binding.Owners < 0 || binding.Owner < 0 || (binding.Owners > 0 && binding.Owner >= binding.Owners) {
		return nil, errors.New("invalid copied owner placement")
	}
	return &binding, nil
}

// newerOrigin resolves one physical slot: the newest logical timestamp wins.
// Class, part sequence and finally in-part order break equal timestamps.
func newerOrigin(a partOrigin, ar sealrollup.Record, b partOrigin, br sealrollup.Record) (bool, error) {
	if ar.Sample.Time != br.Sample.Time {
		return ar.Sample.Time > br.Sample.Time, nil
	}
	if a == b && ar.Sample.Sequence != br.Sample.Sequence {
		return ar.Sample.Sequence > br.Sample.Sequence, nil
	}
	return newerSource(a, ar.Order, b, br.Order)
}

// Metadata has no physical slot or logical timestamp. Its authority remains
// source-local, with the receiving catalog taking precedence over a donor.
func newerSource(a partOrigin, ao uint64, b partOrigin, bo uint64) (bool, error) {
	if a.Class != b.Class {
		return a.Class > b.Class, nil
	}
	if a != b {
		return false, errors.New("incomparable part source orders")
	}
	return ao > bo, nil
}

// InstallCopiedPart atomically ingests verified, unchanged SST bytes and their
// class-0 catalog entry. It is an OFFLINE read-store primitive: the caller owns
// exclusive installation, coherent inventory, lifecycle authority and identity
// adoption. Do not call it on Engine.DBs during intake: use PrepareMove and the
// serial producer's AdoptMove instead. Writable recovery refuses this catalog
// when it has no atomically installed receiving identity/reducer authority.
//
// Input path is retained by hard link; neither successful ingest nor retries
// consume it. A crash exposes both the data and precedence, or neither. Repeating
// a completed installation is a no-op. No point keys or values are rewritten.
func InstallCopiedPart(ctx context.Context, db *pebble.DB, dir, path string, d v2part.Descriptor) (bool, error) {
	return installCopiedPart(ctx, db, dir, path, d, false)
}

func installCopiedPart(ctx context.Context, db *pebble.DB, dir, path string, d v2part.Descriptor, pending bool) (bool, error) {
	return installCopiedPartVerified(ctx, db, dir, path, d, pending, false)
}

// VerifyMovePart certifies transport bytes and rollup semantics once before a durable receipt.
func VerifyMovePart(ctx context.Context, path string, d v2part.Descriptor, dictionary ...*MoveDictionary) error {
	return validateCopiedRollupPart(ctx, path, d, dictionary...)
}

func installCopiedPartVerified(ctx context.Context, db *pebble.DB, dir, path string, d v2part.Descriptor, pending, verified bool, dictionary ...*MoveDictionary) (bool, error) {
	if err := d.Validate(); err != nil {
		return false, err
	}
	if d.Scope.VShard != v2part.GroupVShard || d.Encoding != v2part.DenseEncoding {
		return false, errors.New("copied catalog requires a dense group rollup part")
	}
	var names *MoveDictionary
	if len(dictionary) > 0 {
		names = dictionary[0]
	}
	if err := names.validate(d); err != nil {
		return false, err
	}
	k, err := v2part.DecodeKey(d.FirstKey)
	if err != nil {
		return false, err
	}
	key, err := moveCatalogKey(k)
	if err != nil {
		return false, err
	}
	origin := partOrigin{Class: CopiedPart, Incarnation: d.Source.Incarnation, Stream: d.Source.Stream}
	value, err := json.Marshal(partImport{Version: 1, Origin: origin, Descriptor: d, Dictionary: names, Pending: pending})
	if err != nil {
		return false, err
	}
	// Catalog identity is stable across replay and cannot reclassify local data.
	if b, closer, e := db.Get(key); e == nil {
		same := bytes.Equal(b, value)
		e = closer.Close()
		if !same {
			return false, errors.New("copied part source changed")
		}
		return false, e
	} else if !errors.Is(e, pebble.ErrNotFound) {
		return false, e
	}
	for _, prefix := range partKeyRanges {
		it, err := db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: v2part.PrefixEnd(prefix)})
		if err != nil {
			return false, err
		}
		exists := false
		for ok := it.First(); ok; ok = it.Next() {
			old, e := v2part.DecodeKey(it.Key())
			if e != nil {
				_ = it.Close()
				return false, e
			}
			if old.Group == k.Group && old.Partition == k.Partition && old.Part == k.Part {
				exists = true
				break
			}
		}
		err = errors.Join(it.Error(), it.Close())
		if err != nil {
			return false, err
		}
		if exists {
			return false, errors.New("cannot reclassify an existing live part")
		}
	}
	// SHA256 and all interior keys are checked before any visible mutation.
	if !verified {
		if err = validateCopiedRollupPart(ctx, path, d, names); err != nil {
			return false, err
		}
	}
	if err = ctx.Err(); err != nil {
		return false, err
	}
	_, err = ingestCopiedPart(ctx, db, dir, path, key, value)
	return err == nil, err
}

// ingestCopiedPart atomically adds the pinned immutable data and its binding.
// The caller has verified the file and excluded conflicting scope identities.
func ingestCopiedPart(ctx context.Context, db *pebble.DB, dir, path string, key, value []byte) (int64, error) {
	return ingestCopiedParts(ctx, db, dir, []copiedPartIngest{{path: path, coreKV: coreKV{Key: key, Value: value}}}, nil)
}

type copiedPartIngest struct {
	coreKV
	path    string
	indexed *v2part.Descriptor
}

// Every input data SST must have a disjoint key range. A single catalog SST
// records all their bindings in the same manifest edit as the data files and
// the optional mounted name index SST.
func ingestCopiedParts(ctx context.Context, db *pebble.DB, dir string, parts []copiedPartIngest, firstLinked func()) (int64, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return 0, err
	}
	stage, err := os.MkdirTemp(dir, ".move-install-")
	if err != nil {
		return 0, err
	}
	defer os.RemoveAll(stage)
	paths := make([]string, 0, len(parts)+2)
	var indexes []copiedPartIngest
	for i, p := range parts {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		data := filepath.Join(stage, strconv.Itoa(i)+".sst")
		if err := os.Link(p.path, data); err != nil {
			return 0, err
		}
		paths = append(paths, data)
		if p.indexed != nil && p.indexed.NameIndex.Bytes != 0 {
			if p.indexed.NameIndex.File == (v2part.Digest{}) {
				p.path = data
			}
			indexes = append(indexes, p)
		}
		if i == 0 && firstLinked != nil {
			firstLinked()
		}
	}
	slices.SortFunc(parts, func(a, b copiedPartIngest) int { return bytes.Compare(a.Key, b.Key) })
	catalog := filepath.Join(stage, "catalog.sst")
	f, err := vfs.Default.Create(catalog)
	if err != nil {
		return 0, err
	}
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(f), sstable.WriterOptions{})
	for _, p := range parts {
		if err := w.Set(p.Key, p.Value); err != nil {
			return 0, errors.Join(err, w.Close())
		}
	}
	if err = w.Close(); err != nil {
		return 0, err
	}
	info, err := os.Stat(catalog)
	if err != nil {
		return 0, err
	}
	paths = append(paths, catalog)
	n := info.Size()
	if len(indexes) != 0 {
		index := filepath.Join(stage, "mount-names.sst")
		size, err := writeMountNameIndexes(ctx, index, indexes)
		if err != nil {
			return 0, err
		}
		paths = append(paths, index)
		n += size
	}
	if err = ctx.Err(); err != nil {
		return 0, err
	}
	if err = db.Ingest(paths); err != nil {
		return 0, fmt.Errorf("install copied part: %w", err)
	}
	return n, nil
}

func writeMountNameIndexes(ctx context.Context, path string, parts []copiedPartIngest) (int64, error) {
	slices.SortFunc(parts, func(a, b copiedPartIngest) int {
		return bytes.Compare(a.indexed.SHA256[:], b.indexed.SHA256[:])
	})
	f, err := vfs.Default.Create(path)
	if err != nil {
		return 0, err
	}
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(f), sstable.WriterOptions{})
	for _, part := range parts {
		if err := copyMountNameIndex(ctx, w, part.path, *part.indexed); err != nil {
			return 0, errors.Join(err, w.Close())
		}
	}
	if err := w.Close(); err != nil {
		return 0, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

// A valid transport checksum alone cannot certify archive/frontier semantics.
// This bounded pass validates values without reconstructing a name digest.
func validateCopiedRollupPart(ctx context.Context, path string, d v2part.Descriptor, dictionary ...*MoveDictionary) error {
	var dict *MoveDictionary
	if len(dictionary) > 0 {
		dict = dictionary[0]
	}
	if err := dict.validate(d); err != nil {
		return err
	}
	v2part.RegisterPolicies(d.Coverage.Policies)
	type limits struct {
		order   uint64
		summary bool
		slots   map[uint32]int64
		meta    *RollupMetadata
		policy  RollupPolicy
	}
	names := map[v2part.ID]*limits{}
	err := v2part.Read(ctx, path, &d, func(k v2part.Key, b []byte) error {
		if err := dict.resolve(&k); err != nil {
			return err
		}
		if k.Ordinal != 0 {
			return errors.New("invalid copied rollup key")
		}
		entry := names[k.Metric]
		if entry == nil {
			entry = &limits{slots: map[uint32]int64{}}
			names[k.Metric] = entry
		}
		if k.Archive == v2part.MetadataArchive {
			m, decodeErr := DecodeRollupMetadata(k.Metric, k.Group, b)
			if err := decodeErr; err != nil {
				return err
			}
			if k.BlockStart != 0 || entry.meta != nil || (m.Version < 1 || m.Version > 4) || m.ID == 0 || m.Frontier.Order == 0 || m.Version < 4 && m.ResetOrder > m.Frontier.Order || (m.Version == 1 && (m.ResetOrder != 0 || m.Expired)) || (m.Expired && m.Version < 4 && m.ResetOrder != m.Frontier.Order) {
				return errors.New("invalid copied rollup metadata")
			}
			if err := json.Unmarshal(m.Policy, &entry.policy); err != nil {
				return err
			}
			canonical, err := EncodeRollupPolicy(entry.policy)
			if err != nil {
				return err
			}
			if entry.policy.Name != k.Metric || entry.policy.Group != k.Group || !bytes.Equal(canonical, m.Policy) {
				return errors.New("copied rollup policy mismatch")
			}
			digest, err := sealrollup.PolicyDigest(entry.policy.Config)
			if err != nil {
				return err
			}
			if digest != m.Frontier.Policy || m.Frontier.Order < d.Source.MinOrder || m.Frontier.Order > d.Source.MaxOrder {
				return errors.New("copied rollup frontier mismatch")
			}
			entry.meta = &m
			return nil
		}
		entry.summary = entry.summary || v2part.HasOrderSummary(b)
		records, err := v2part.DecodeSlots(k.Archive, k.BlockStart, b)
		if err != nil {
			return err
		}
		for _, r := range records {
			if r.Order < d.Source.MinOrder || r.Order > d.Source.MaxOrder {
				return errors.New("copied record outside source frontier")
			}
			entry.order = max(entry.order, r.Order)
			entry.slots[k.Archive] = max(entry.slots[k.Archive], r.Slot)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for _, entry := range names {
		if entry.meta == nil || entry.order > entry.meta.Frontier.Order {
			return errors.New("copied record lacks its source metadata")
		}
		if entry.summary && (len(entry.policy.Config.Archives) != 1 || entry.meta.Version < 4 && entry.meta.ResetOrder != 0) {
			return errors.New("order summary under history policy or legacy reset")
		}
		for archive, slot := range entry.slots {
			if uint64(archive) >= uint64(len(entry.policy.Config.Archives)) || slot >= entry.policy.Config.Archives[archive].Count {
				return errors.New("copied rollup slot outside policy")
			}
		}
	}
	return nil
}

func snapshotHasCopiedParts(snapshot *pebble.Snapshot) (bool, error) {
	it, err := snapshot.NewIter(&pebble.IterOptions{LowerBound: movePartPrefix, UpperBound: v2part.PrefixEnd(movePartPrefix)})
	if err != nil {
		return false, err
	}
	found := it.First()
	return found, errors.Join(it.Error(), it.Close())
}

// The comparison class occupies one bit in the query's order space. This is
// deliberately below Tick's four archive bits, and is never written into an SST.
// Receiver writes, including pre-attach writes, win equal-time conflicts.
const moveLiveOrder = uint64(1) << 58

func moveVersionRecord(r *sealrollup.Record, binding *partImport) error {
	mapOrder := func(order uint64) (uint64, error) {
		if order == 0 {
			return 0, nil
		}
		if order >= moveLiveOrder {
			return 0, errors.New("move version order exhausted")
		}
		if binding == nil {
			return moveLiveOrder + order, nil
		}
		base := binding.BaseOrder
		if base == 0 {
			base = binding.Descriptor.Source.MinOrder
		}
		minOrder := binding.Descriptor.Source.MinOrder
		if base < minOrder || order >= moveLiveOrder-(base-minOrder) {
			return 0, errors.New("copied version order exhausted")
		}
		return base + order - minOrder, nil
	}
	order, err := mapOrder(r.Order)
	if err != nil {
		return err
	}
	if r.Upto != 0 {
		upto, err := mapOrder(r.Upto >> 4)
		if err != nil {
			return err
		}
		r.Upto = sealrollup.Tick(upto, int(r.Upto&15))
	}
	r.Order = order
	r.Sample.Sequence = order
	return nil
}

// Allocate one receiving range per donor stream, retaining holes so bounds on
// older events (Upto) translate by the same offset as records. Bindings and the
// receiving identity are published in the same manifest edit.
func moveOrderBases(db *pebble.DB, parts []MovePart) (map[partOrigin]uint64, error) {
	bases := map[partOrigin]uint64{}
	maxima := map[partOrigin]uint64{}
	var streams []partOrigin
	remember := func(o partOrigin, maximum uint64) {
		if _, ok := maxima[o]; !ok {
			streams = append(streams, o)
		}
		maxima[o] = max(maxima[o], maximum)
	}
	it, err := db.NewIter(&pebble.IterOptions{LowerBound: movePartPrefix, UpperBound: v2part.PrefixEnd(movePartPrefix)})
	if err != nil {
		return nil, err
	}
	defer it.Close()
	for valid := it.First(); valid; valid = it.Next() {
		var b partImport
		if err = json.Unmarshal(it.Value(), &b); err != nil {
			return nil, err
		}
		if b.Pending {
			continue
		}
		minimum, maximum := b.Descriptor.Source.MinOrder, b.Descriptor.Source.MaxOrder
		base := b.BaseOrder
		if base == 0 {
			base = minimum
		} // legacy identity mapping
		if minimum == 0 || maximum < minimum || base < minimum {
			return nil, errors.New("invalid copied order base")
		}
		offset := base - minimum
		if old, ok := bases[b.Origin]; ok && old != offset {
			return nil, errors.New("copied stream order range changed")
		}
		bases[b.Origin] = offset
		remember(b.Origin, maximum)
	}
	if err = it.Error(); err != nil {
		return nil, err
	}
	for _, part := range parts {
		d := part.Descriptor
		if d.Source.MinOrder == 0 || d.Source.MaxOrder < d.Source.MinOrder {
			return nil, errors.New("invalid copied order range")
		}
		remember(partOrigin{Class: CopiedPart, Incarnation: d.Source.Incarnation, Stream: d.Source.Stream}, d.Source.MaxOrder)
	}
	next := uint64(0)
	for o, offset := range bases {
		if offset >= moveLiveOrder || maxima[o] >= moveLiveOrder-offset {
			return nil, errors.New("copied order range exhausted")
		}
		next = max(next, offset+maxima[o])
	}
	for _, o := range streams {
		if _, ok := bases[o]; ok {
			continue
		}
		if maxima[o] >= moveLiveOrder-next {
			return nil, errors.New("copied order range exhausted")
		}
		bases[o] = next
		next += maxima[o]
	}
	// Stream extensions keep their offset. They may not consume another
	// stream's reserved prefix, including holes retained for old Upto bounds.
	for i, o := range streams {
		for _, other := range streams[:i] {
			if bases[o] < bases[other]+maxima[other] && bases[other] < bases[o]+maxima[o] {
				return nil, errors.New("copied stream order ranges overlap")
			}
		}
	}
	return bases, nil
}
