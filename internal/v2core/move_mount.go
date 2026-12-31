package v2core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/go-graphite/go-carbon/internal/filestamp"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// MoveMountStats measures the attachment itself. The transport bytes and offline
// validation belong to the caller. BytesWritten counts catalog SST and batch bytes.
type MoveMountStats struct {
	PerNameMutations uint64
	PartsPublished   uint64
	BytesWritten     int64
}

type mountedPart struct {
	partImport
	key  []byte
	path string
}

const mountIngestBatch = 512

// MountVerifiedMove attaches name-keyed files to empty coverage without a
// receiving ID catalog. The caller must fence intake across every producer and
// have verified every immutable file with VerifyCoverageMovePart before calling. Each
// owner's manifest commit is atomic and independently replayable.
func (e *coreEngine) MountVerifiedMove(ctx context.Context, id string, parts []MovePart) (MoveMountStats, error) {
	var stats MoveMountStats
	if !e.cfg.Rollups || e.identities.partDict() != nil || len(parts) == 0 || id == "" {
		return stats, errors.New("coverage mount requires a name-keyed rollup target and verified parts")
	}
	if err := e.submissionError(); err != nil {
		return stats, err
	}
	byOwner := make([][]mountedPart, len(e.owners))
	seen := make(map[string]bool, len(parts))
	type coveragePolicy struct {
		group  v2part.Group
		digest v2part.Digest
	}
	var policies [v2part.VirtualShards]coveragePolicy
	source := parts[0].Descriptor.Source
	for _, part := range parts {
		d := part.Descriptor
		if err := d.Validate(); err != nil {
			return stats, err
		}
		if d.DictGeneration != 0 || part.Dictionary != nil || d.Scope.VShard != v2part.GroupVShard || len(d.VShards) == 0 ||
			d.Source.Incarnation != source.Incarnation || d.Source.Stream != source.Stream || d.Source.MinOrder == 0 || d.Source.MaxOrder >= moveLiveOrder {
			return stats, errors.New("coverage mount requires exact name-keyed coverage from one source")
		}
		_, digest, err := mountPolicy(d)
		if err != nil {
			return stats, err
		}
		policy := coveragePolicy{group: d.Scope.Group, digest: digest}
		owner := int(d.VShards[0]) % len(byOwner)
		for _, shard := range d.VShards {
			if int(shard)%len(byOwner) != owner {
				return stats, errors.New("coverage mount part spans receiving owners")
			}
			if old := policies[shard]; old.group != "" && old != policy {
				return stats, errors.New("coverage mount requires one archive policy per vshard")
			}
			policies[shard] = policy
		}
		key, err := mountCatalogKey(d)
		if err != nil {
			return stats, err
		}
		if seen[string(key)] {
			return stats, errors.New("duplicate coverage mount part identity")
		}
		seen[string(key)] = true
		binding := partImport{Version: 1, Origin: partOrigin{Class: CopiedPart, Incarnation: d.Source.Incarnation, Stream: d.Source.Stream}, Descriptor: d, Mount: id}
		byOwner[owner] = append(byOwner[owner], mountedPart{partImport: binding, key: key, path: part.Path})
	}
	// Check every destination before publishing any owner. Hold the intake
	// fence through installation so another producer cannot fill the coverage.
	legacy := make([]bool, len(byOwner))
	for owner, parts := range byOwner {
		if len(parts) == 0 {
			continue
		}
		err := e.owners[owner].runMove(func(o *coreOwner) error { return o.checkMount(ctx, id, parts, &legacy[owner]) }, false)
		if err != nil {
			return stats, err
		}
	}
	for owner, parts := range byOwner {
		if len(parts) == 0 {
			continue
		}
		err := e.owners[owner].runMove(func(o *coreOwner) error { return o.mount(ctx, parts, legacy[owner], &stats) }, true)
		if err != nil {
			return stats, err
		}
	}
	return stats, nil
}

// VerifyCoverageMovePart validates the mount's single-schema, name-keyed
// format. The ordered SST permits the validation to retain just one name's
// frontier and a decoding buffer. The full walk stays off the owner queue.
func VerifyCoverageMovePart(ctx context.Context, part MovePart) error {
	return VerifyCoverageMovePartWithReceipt(ctx, part, filestamp.Stamp{})
}

// VerifyCoverageMovePartWithReceipt binds a successful upload checksum to the
// file the verifier scans. A zero stamp selects full checksum verification.
func VerifyCoverageMovePartWithReceipt(ctx context.Context, part MovePart, stamp filestamp.Stamp) error {
	return verifyCoverageMovePart(part, func(visit func(uint32, int64, uint32, []byte, bool) error) error {
		return v2part.ReadNameRecords(ctx, part.Path, part.Descriptor, stamp, visit)
	})
}

// VerifyCoverageMovePartFrom applies the same coverage checks to a streamed
// SST. A successful scan still requires the caller's whole-file checksum.
func VerifyCoverageMovePartFrom(ctx context.Context, part MovePart, file sstable.ReadableFile) error {
	return verifyCoverageMovePart(part, func(visit func(uint32, int64, uint32, []byte, bool) error) error {
		return v2part.ReadNameRecordsFrom(ctx, file, part.Descriptor, visit)
	})
}

func verifyCoverageMovePart(part MovePart, read func(func(uint32, int64, uint32, []byte, bool) error) error) error {
	d := part.Descriptor
	if d.DictGeneration != 0 || part.Dictionary != nil || len(d.VShards) == 0 {
		return errors.New("coverage mount requires exact name-keyed parts")
	}
	schema, digest, err := mountPolicy(d)
	if err != nil {
		return err
	}
	var records []sealrollup.Record
	var order uint64
	var seenName, envelope, summary bool
	minOrder, maxOrder := d.Source.MinOrder, d.Source.MaxOrder
	err = read(func(archive uint32, slot int64, ordinal uint32, data []byte, newName bool) error {
		if newName {
			if seenName && !envelope {
				return errors.New("mounted record lacks metadata")
			}
			seenName, order, envelope, summary = true, 0, false, false
		}
		if envelope || ordinal != 0 {
			return errors.New("invalid mounted rollup key")
		}
		metadata := data
		if archive != v2part.MetadataArchive {
			if uint64(archive) >= uint64(len(schema.Archives)) {
				return errors.New("mounted archive outside policy")
			}
			header, run, err := v2part.SplitHeader(data)
			if err != nil {
				return err
			}
			summary = summary || v2part.HasOrderSummary(run)
			records, err = v2part.VerifySlotsInto(records[:0], archive, slot, run)
			if err != nil {
				return err
			}
			count := schema.Archives[archive].Count
			for i := range records {
				record := &records[i]
				if record.Order < minOrder || record.Order > maxOrder || record.Slot >= count {
					return errors.New("mounted record outside source frontier or policy")
				}
				order = max(order, record.Order)
			}
			if header == nil {
				return nil
			}
			metadata = header
			slot = 0 // The logical envelope key of a folded header.
		}
		meta, slim, err := decodeRollupMetadataHeader(metadata)
		if err != nil {
			return err
		}
		if !slim || slot != 0 || meta.Version < 1 || meta.Version > 4 || meta.ID == 0 ||
			meta.Frontier.Policy != digest || meta.Frontier.Order < minOrder || meta.Frontier.Order > maxOrder || meta.Frontier.Order < order ||
			meta.Version < 4 && meta.ResetOrder > meta.Frontier.Order ||
			meta.Version == 1 && (meta.ResetOrder != 0 || meta.Expired) ||
			meta.Expired && meta.Version < 4 && meta.ResetOrder != meta.Frontier.Order ||
			summary && (len(schema.Archives) != 1 || meta.Version < 4 && meta.ResetOrder != 0) {
			return errors.New("invalid mounted rollup metadata")
		}
		envelope = true
		return nil
	})
	if err == nil && !envelope {
		return errors.New("mounted record lacks metadata")
	}
	return err
}

func mountPolicy(d v2part.Descriptor) (sealrollup.Config, v2part.Digest, error) {
	var schema sealrollup.Config
	if len(d.Coverage.Policies) == 0 {
		return schema, v2part.Digest{}, errors.New("coverage mount lacks archive policy")
	}
	first := d.Coverage.Policies[0]
	if err := json.Unmarshal(first.Definition, &schema); err != nil {
		return schema, v2part.Digest{}, err
	}
	digest, err := sealrollup.PolicyDigest(schema)
	if err != nil {
		return schema, v2part.Digest{}, err
	}
	if !v2part.TablePolicies(d.Coverage.Policies)[digest] {
		return schema, v2part.Digest{}, errors.New("coverage mount lacks canonical archive policy")
	}
	if len(d.Coverage.Policies) != len(schema.Archives) {
		return schema, v2part.Digest{}, errors.New("coverage mount requires one archive policy")
	}
	for i, policy := range d.Coverage.Policies {
		if policy.Archive != uint32(i) || policy.Digest != first.Digest {
			return schema, v2part.Digest{}, errors.New("coverage mount requires one archive policy")
		}
	}
	return schema, digest, nil
}

func mountCatalogKey(d v2part.Descriptor) ([]byte, error) {
	k, err := v2part.DecodeKey(d.FirstKey)
	if err != nil {
		return nil, err
	}
	return moveCatalogKey(k)
}

// The owner operation has flushed all accepted and young rows before checking
// immutable inventories. Treat expiry envelopes and unknown legacy coverage
// as occupied. Only bindings staged by this exact move can be resumed.
func (o *coreOwner) checkMount(ctx context.Context, id string, parts []mountedPart, legacy *bool) error {
	if o.rollups.expire != nil {
		return errors.New("coverage mount requires inactivity expiry to be disabled")
	}
	var covered [v2part.VirtualShards]bool
	expected := make(map[string]v2part.Digest, len(parts))
	for _, p := range parts {
		expected[string(p.key)] = p.Descriptor.SHA256
		for _, shard := range p.Descriptor.VShards {
			covered[shard] = true
		}
	}
	o.gc.mu.Lock()
	inventory := o.gc.inventory
	pin := o.db.NewSnapshot()
	o.gc.mu.Unlock()
	defer pin.Close()
	mounted := make(map[string]bool)
	active, err := checkMountBindings(pin, id, expected, &covered, mounted)
	if err != nil {
		return err
	}
	// A fully committed owner can be replayed after its receipt is lost.
	if active == len(parts) {
		return nil
	}
	if active != 0 {
		return errors.New("partially published coverage mount")
	}
	for _, d := range inventory.bindings {
		if d.Scope.VShard != v2part.GroupVShard && covered[d.Scope.VShard] || len(d.VShards) == 0 && d.Scope.VShard == v2part.GroupVShard {
			return errors.New("coverage mount intersects sealed or unknown vshards")
		}
		for _, shard := range d.VShards {
			if covered[shard] {
				return errors.New("coverage mount intersects sealed vshards")
			}
		}
		k, err := mountCatalogKey(*d)
		if err != nil {
			return err
		}
		if _, exists := expected[string(k)]; exists {
			return errors.New("coverage mount reuses a live part identity")
		}
	}
	it, err := pin.NewIter(rollupScanBounds())
	if err != nil {
		return err
	}
	defer it.Close()
	for valid := it.First(); valid; {
		if err := ctx.Err(); err != nil {
			return err
		}
		k, err := v2part.DecodeKey(it.Key())
		if err != nil {
			return err
		}
		catalogKey, err := moveCatalogKey(k)
		if err != nil {
			return err
		}
		if _, incoming := expected[string(catalogKey)]; incoming || covered[k.VShard] {
			binding, err := readPartImport(pin, k)
			if err != nil {
				return err
			}
			if binding == nil || binding.Mount != id || !binding.Pending {
				return errors.New("coverage mount intersects existing archive rows")
			}
		}
		*legacy = *legacy || !mounted[string(catalogKey)]
		scope, err := partScopeKey(k)
		if err != nil {
			return err
		}
		valid = it.SeekGE(v2part.PrefixEnd(scope))
	}
	return it.Error()
}

func checkMountBindings(pin *pebble.Snapshot, id string, expected map[string]v2part.Digest, covered *[v2part.VirtualShards]bool, mounted map[string]bool) (int, error) {
	it, err := pin.NewIter(&pebble.IterOptions{LowerBound: movePartPrefix, UpperBound: v2part.PrefixEnd(movePartPrefix)})
	if err != nil {
		return 0, err
	}
	defer it.Close()
	active := 0
	for valid := it.First(); valid; valid = it.Next() {
		var binding partImport
		if err := json.Unmarshal(it.Value(), &binding); err != nil {
			return 0, err
		}
		if binding.Mount != "" {
			mounted[string(it.Key())] = true
		}
		checksum, present := expected[string(it.Key())]
		if present {
			if binding.Mount != id || checksum != binding.Descriptor.SHA256 {
				return 0, errors.New("coverage mount reuses a copied part identity")
			}
			if !binding.Pending {
				active++
			}
			continue
		}
		if len(binding.Descriptor.VShards) == 0 {
			return 0, errors.New("coverage mount intersects unknown copied vshards")
		}
		for _, shard := range binding.Descriptor.VShards {
			if shard >= v2part.VirtualShards {
				return 0, errors.New("invalid copied vshard")
			}
			if covered[shard] {
				return 0, errors.New("coverage mount intersects copied vshards")
			}
		}
	}
	return active, it.Error()
}

func (o *coreOwner) mount(ctx context.Context, parts []mountedPart, legacy bool, stats *MoveMountStats) error {
	stage := filepath.Join(o.dir, ".move-mount-stage")
	if err := os.RemoveAll(stage); err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	// Nearby catalog keys keep the binding SST ranges local. Within each
	// window, stage disjoint data ranges together. All staged bindings remain
	// hidden until the entire owner is ready to become visible.
	slices.SortFunc(parts, func(a, b mountedPart) int { return bytes.Compare(a.key, b.key) })
	batch := o.db.NewBatch()
	defer batch.Close()
	for window := range slices.Chunk(parts, mountIngestBatch) {
		if err := o.stageMount(ctx, window, stage, batch, stats); err != nil {
			return err
		}
	}
	if batch.Empty() {
		stats.PartsPublished += uint64(len(parts))
		return nil
	}
	if !legacy {
		if err := batch.Set(mountOnlyLSMKey, []byte{1}, nil); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n := len(batch.Repr())
	o.gc.mu.Lock()
	err := batch.Commit(pebble.Sync)
	if err == nil {
		o.gc.moveEpoch++
	}
	o.gc.mu.Unlock()
	if err != nil {
		return err
	}
	stats.BytesWritten += int64(n)
	stats.PartsPublished += uint64(len(parts))
	for _, p := range parts {
		o.rollups.mounts = append(o.rollups.mounts, p.Descriptor)
	}
	return nil
}

func (o *coreOwner) stageMount(ctx context.Context, parts []mountedPart, stage string, activation *pebble.Batch, stats *MoveMountStats) error {
	slices.SortFunc(parts, func(a, b mountedPart) int {
		return bytes.Compare(a.Descriptor.FirstKey, b.Descriptor.FirstKey)
	})
	pending := make([]copiedPartIngest, 0, len(parts))
	var lastKey []byte
	ingest := func() error {
		n, err := ingestCopiedParts(ctx, o.db, stage, pending, func() {
			if o.stage != nil {
				o.stage("move-mount-mid-batch")
			}
		})
		if err != nil {
			return err
		}
		stats.BytesWritten += n
		pending = pending[:0]
		if o.stage != nil {
			o.stage("move-staged-part")
			o.stage("move-mount-batch")
		}
		return nil
	}
	for _, p := range parts {
		if err := ctx.Err(); err != nil {
			return err
		}
		visible, err := json.Marshal(p.partImport)
		if err != nil {
			return err
		}
		p.Pending = true
		hidden, err := json.Marshal(p.partImport)
		if err != nil {
			return err
		}
		if value, closer, err := o.db.Get(p.key); err == nil {
			active, staged := bytes.Equal(value, visible), bytes.Equal(value, hidden)
			if err := closer.Close(); err != nil {
				return err
			}
			if active {
				continue
			}
			if !staged {
				return errors.New("coverage mount binding changed")
			}
		} else if errors.Is(err, pebble.ErrNotFound) {
			if len(pending) > 0 && bytes.Compare(lastKey, p.Descriptor.FirstKey) >= 0 {
				if err := ingest(); err != nil {
					return err
				}
			}
			pending = append(pending, copiedPartIngest{path: p.path, coreKV: coreKV{Key: p.key, Value: hidden}, indexed: &p.Descriptor})
			lastKey = p.Descriptor.LastKey
		} else {
			return err
		}
		if err := activation.Set(p.key, visible, nil); err != nil {
			return err
		}
	}
	if len(pending) != 0 {
		return ingest()
	}
	return nil
}

func readMounts(snapshot *pebble.Snapshot) ([]v2part.Descriptor, error) {
	it, err := snapshot.NewIter(&pebble.IterOptions{LowerBound: movePartPrefix, UpperBound: v2part.PrefixEnd(movePartPrefix)})
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var mounts []v2part.Descriptor
	for valid := it.First(); valid; valid = it.Next() {
		var b partImport
		if err := json.Unmarshal(it.Value(), &b); err != nil {
			return nil, err
		}
		if b.Mount != "" && !b.Pending {
			mounts = append(mounts, b.Descriptor)
		}
	}
	return mounts, it.Error()
}

// seedMount resolves only the locally written name. The copied stream retains
// its own identity and order. The local frontier inherits its maximum event
// time so the first receiving seal marks late corrections like ordinary adoption.
func (r *coreRollups) seedMount(cursor *headerCursor, m *PolicyIdentity, meta *metricMetadata) error {
	for _, d := range r.mounts {
		if _, ok := slices.BinarySearch(d.VShards, m.vshard); !ok {
			continue
		}
		k := v2part.Key{Group: d.Scope.Group, Part: d.Scope.Part, Partition: d.Scope.Partition, VShard: m.vshard, Metric: v2part.ID(m.Name()), Archive: v2part.MetadataArchive}
		key, err := v2part.Encode(k)
		if err != nil {
			return err
		}
		if !cursor.SeekGE(key) || !bytes.Equal(cursor.Key(), key) {
			if err := cursor.Error(); err != nil {
				return err
			}
			continue
		}
		source, err := DecodeRollupMetadata(k.Metric, k.Group, cursor.Value())
		if err != nil {
			return err
		}
		if !m.definitionEqual(source.Policy) {
			return errors.New("mounted rollup policy mismatch")
		}
		meta.Frontier.MaxTime = max(meta.Frontier.MaxTime, source.Frontier.MaxTime)
	}
	return nil
}
