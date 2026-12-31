package v2core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"slices"
	"sort"
	"sync"
	"unsafe"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// RollupSnapshot is a directory over immutable part keys in a pinned snapshot.
// Atomic bindings enumerate parts; only added parts seek over archive values.
// A prior directory shares immutable scopes and latest metadata. Per-name part
// membership stays in the sorted SST, accessed through the pinned snapshot.
// The caller retains snapshot until all directory consumers have returned.
type RollupSnapshot struct {
	opened     *OpenedRollupParts
	identities *PolicyCatalog
	// Copy-only state is absent from ordinary per-name directories.
	moves            map[*snapshotMetric]*snapshotMove
	sourceIdentities map[partOrigin]*PolicyCatalog
	partOverrides    map[*snapshotMetric][]*readPartMetric
	copiedLSMOnly    bool // the pinned manifest has no external parts
	hasMounted       bool // the pinned manifest includes mounted coverage

	snapshot       *pebble.Snapshot
	directory      string
	routes         map[partRoute][]*readPart
	parts          map[string]*readPart
	metrics        map[string]*snapshotMetric
	cache          *RollupReadCache
	directoryBytes int64
	bindingSet     *RollupInventory
	inventory      map[string][]string // descriptor binding -> immutable routed part scopes
	hasCopied      bool
	hasRetirements bool
}

// Shared only by readers. Entries own scalar records and scope strings, never
// snapshots, metadata objects, writer arenas or an earlier cache generation.
type rollupRangeCache = RollupReadCache

type RollupReadCache struct {
	mu           sync.Mutex
	entries      map[archiveRange][]*archiveResult
	bytes, limit int64
	clock        uint64
	count        int
	streamed     [rollupReadCacheEntries]uint64
	streamedNext int
}

// NewRollupReadCache owns only bounded scalar records, never a generation pin.
func NewRollupReadCache(limit int64) *RollupReadCache {
	return &RollupReadCache{entries: map[archiveRange][]*archiveResult{}, limit: max(0, limit)}
}

const rollupReadCacheBytes = 16 << 20
const rollupReadCacheEntries = 64

// RawArchiveStreamMinSlots keeps small raw ranges on the ordinary cache path.
const RawArchiveStreamMinSlots = 2 * v2part.MaxDenseSlots
const rawArchiveRowGroup = 64

var rawArchiveStreamSeed = maphash.MakeSeed()

// ErrRawArchiveReplay asks a render to discard provisional writes and use
// the normal resolver. A render may have put an earlier interval into its output.
var ErrRawArchiveReplay = errors.New("raw archive needs precedence resolution")

type archiveRange struct {
	name        string
	archive     int
	first, last int64
}

// A second use can build an ordinary cache entry. Only keep fingerprints of
// first-use ranges so streaming itself does not allocate or retain names.
// The caller holds mu. A collision only admits the range to the normal cache.
func (c *RollupReadCache) firstStream(key archiveRange) bool {
	if c.limit == 0 {
		return true
	}
	fingerprint := maphash.Comparable(rawArchiveStreamSeed, key) | 1
	if slices.Contains(c.streamed[:], fingerprint) {
		return false
	}
	c.streamed[c.streamedNext] = fingerprint
	c.streamedNext = (c.streamedNext + 1) % len(c.streamed)
	return true
}

type archiveResult struct {
	records            []slotCandidate
	sources            []archiveSource // Index zero carries the origin of the metric metadata.
	parts              map[string]struct{}
	bytes              int64
	frontier, revision uint64
	age                uint64
}

type archiveSource struct {
	origin   partOrigin
	sequence uint64
}

type partRoute struct {
	group v2part.Group
	shard uint16
}

type readPart struct {
	// Bare-snapshot reads reuse the descriptor validated while loading this
	// immutable scope. Registry-backed reads already retain their opened parts.
	descriptor  *v2part.Descriptor
	young       *packedYoungPart
	first, last string
	id          string
	key         v2part.Key // immutable part scope; names come from the metric policy
	metrics     map[string]*readPartMetric
	bytes       int64
	origin      partOrigin
	imported    *partImport
}
type readMetricState struct {
	*PolicyIdentity
	meta metricMetadata
}
type readPartMetric struct {
	part *readPart
	readMetricState
}

// A generation owns one latest metadata value per name, independent of how
// many immutable parts contain it. No separate per-part metric object survives.
type snapshotMetric struct{ latest readMetricState }
type sourceMetadata struct {
	ID uint64
	metricMetadata
}
type snapshotMove struct {
	origin    partOrigin
	origins   map[partOrigin]sourceMetadata
	copied    bool
	mounted   bool
	authority *moveAuthority
}

// NewRollupSnapshot reuses immutable identities and the owner binding set;
// nil identities come from prior, nil bindings scan the snapshot.
func NewRollupSnapshot(ctx context.Context, snapshot *pebble.Snapshot, prior *RollupSnapshot, identities *PolicyCatalog, bindings *RollupInventory, cacheLimit ...int64) (*RollupSnapshot, error) {
	if identities == nil && prior != nil {
		identities = prior.identities
	}
	if identities == nil {
		identities = &PolicyCatalog{}
	}
	// With opened parts, this directory enumerates the local sealed inventory.
	// Indexed mounts use a separate name projection over the same publication.
	opened, _ := ctx.Value(openedPartsContext{}).(*OpenedRollupParts)
	if opened == nil {
		// Copy presence is fixed for the lifetime of a pinned snapshot.
		copied := prior.MatchesCopiedSnapshot(snapshot)
		if !copied {
			var err error
			copied, err = snapshotHasCopiedParts(snapshot)
			if err != nil {
				return nil, err
			}
		}
		if copied {
			return newCopiedRollupSnapshot(ctx, snapshot, prior, identities, cacheLimit...)
		}
	}
	limit := int64(rollupReadCacheBytes)
	if len(cacheLimit) > 0 {
		limit = max(0, min(limit, cacheLimit[0]))
	}
	retired, err := snapshotMoveRetirements(snapshot, bindings)
	if err != nil {
		return nil, err
	}
	hasRetirements := len(retired) != 0
	if prior != nil && (hasRetirements || prior.hasRetirements) {
		// Owner publications share the retirement slice until its coverage changes.
		// A standalone snapshot with retirements rebuilds its directory.
		if !hasRetirements || prior.bindingSet == nil || len(prior.bindingSet.retired) != len(retired) ||
			&prior.bindingSet.retired[0] != &retired[0] {
			prior = nil
		}
	}
	directory, _ := ctx.Value(archiveDirectoryContext{}).(string)
	out := &RollupSnapshot{hasRetirements: hasRetirements, opened: opened, identities: identities, snapshot: snapshot, directory: directory, bindingSet: bindings, parts: map[string]*readPart{}, metrics: map[string]*snapshotMetric{}}
	if prior != nil && prior.cache != nil && prior.cache.limit == limit {
		out.cache = prior.cache
	} else {
		out.cache = &RollupReadCache{entries: map[archiveRange][]*archiveResult{}, limit: limit}
	}

	// The descriptor namespace is published atomically with the data. Walking
	// these small adjacent keys avoids seeking every old scope through the SSTs.
	selected := map[string]v2part.Descriptor{}
	inventory, scopes, err := rollupInventory(ctx, snapshot, prior, bindings, retired, selected)
	if err != nil {
		return nil, err
	}
	out.inventory = inventory
	prefix := []byte{'G', 'C', 'P', 3}
	var it *archiveIter
	if inventory == nil {
		it, err = newArchiveIter(ctx, snapshot, &pebble.IterOptions{LowerBound: prefix, UpperBound: v2part.PrefixEnd(prefix)})
		if err != nil {
			return nil, err
		}
		defer it.Close()
		// Bare GCP3 fixtures have no core frontier or atomic inventory
		// bindings. ID-keyed parts are only ever published with descriptors.
		for valid := it.First(); valid; {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			key, err := v2part.Decode(it.Key())
			if err != nil {
				return nil, err
			}
			scope, err := v2part.PartitionPrefixForGroup(key.Group, key.VShard, key.Partition)
			if err != nil {
				return nil, err
			}
			scope = append(scope, key.Part[:]...)
			scopes = append(scopes, string(scope))
			valid = it.SeekGE(v2part.PrefixEnd(scope))
		}
		if err := it.Error(); err != nil {
			return nil, err
		}
	}

	if prior != nil {
		live := make(map[string]bool, len(scopes))
		for _, id := range scopes {
			live[id] = true
		}
		for id := range prior.parts {
			if !live[id] {
				fresh, err := NewRollupSnapshot(ctx, snapshot, nil, identities, bindings, cacheLimit...)
				if err == nil && prior.cache != nil && prior.cache.limit == limit {
					fresh.cache = prior.cache
				}
				return fresh, err
			}
		}
	}

	// Latest metadata is the only name-sized read structure. Each newly loaded
	// part uses a transient sorted SST walk; its membership remains in the SST.
	// A part is merged and dropped before the next is read, so one decoded part
	// is live at a time. A part's own directory is read through only that file
	// (merging every live file per metadata seek makes catch-up quadratic); a
	// descriptor's scopes are adjacent in scopes, so one file is open at a time.
	if prior != nil {
		out.metrics = make(map[string]*snapshotMetric, len(prior.metrics))
		for name, m := range prior.metrics {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			out.metrics[name] = m
		}
	}
	out.routes = map[partRoute][]*readPart{}
	changed := false
	var partIt *archiveIter
	var partDigest v2part.Digest
	defer func() {
		if partIt != nil {
			_ = partIt.Close()
		}
	}()
	for _, id := range scopes {
		var part *readPart
		if prior != nil {
			part = prior.parts[id]
		}
		if descriptor, ok := selected[id]; part == nil && ok && opened.HasYoungParts() {
			if p := opened.byIdentity[archivePartIdentity{descriptor.Scope.Group, descriptor.Scope.Part}]; p != nil && p.young != nil {
				part, err = readYoungRollupPart(ctx, id, p.young, identities)
				if err != nil {
					return nil, err
				}
			}
		}
		if descriptor, ok := selected[id]; part == nil && ok {
			if partIt == nil || partDigest != descriptor.SHA256 {
				if partIt != nil {
					err, partIt = partIt.Close(), nil
					if err != nil {
						return nil, err
					}
				}
				if partIt, err = newArchiveIterSelected(ctx, snapshot, nil, nil, descriptor); err != nil {
					return nil, err
				}
				partDigest = descriptor.SHA256
			}
			if part, err = readRollupPart(ctx, partIt, []byte(id), identities); err != nil {
				return nil, err
			}
			part.descriptor = &descriptor
		}
		if part == nil {
			if it == nil {
				return nil, errors.New("missing rollup scope descriptor")
			}
			part, err = readRollupPart(ctx, it, []byte(id), identities)
			if err != nil {
				return nil, err
			}
		}
		if out.parts[id] != nil {
			return nil, errors.New("duplicate rollup scope binding")
		}
		out.parts[id] = part
		route := partRoute{part.key.Group, part.key.VShard}
		out.routes[route] = append(out.routes[route], part)
		out.directoryBytes += part.bytes
		if prior != nil && prior.parts[id] != nil {
			continue
		}
		changed = true
		for name, pm := range part.metrics {
			old := out.metrics[name]
			latest := pm.readMetricState
			if old != nil {
				if old.latest.PolicyIdentity != pm.PolicyIdentity {
					return nil, errors.New("inconsistent rollup identity/policy")
				}
				if !pm.meta.after(old.latest.meta) {
					latest = old.latest
				}
			}
			out.metrics[name] = &snapshotMetric{latest: latest}
		}
		part.metrics = nil // retire every per-name/per-part object except latest metadata
	}
	if !changed && prior != nil {
		out.metrics = prior.metrics
	}
	out.directoryBytes += int64(len(out.metrics)) * int64(unsafe.Sizeof(snapshotMetric{})+64)

	for id, scopes := range out.inventory {
		out.directoryBytes += int64(64 + len(id) + len(scopes)*16)
	}
	return out, nil
}

// metricParts probes only the routed scopes whose sorted name bounds overlap.
// Common parts retain no series directory: metadata is decoded by the request's
// existing iterator. Use the request name instead of reverse-resolving its ID.
// Source-local authority is kept separately for moved names.
func (s *RollupSnapshot) metricParts(name string, m *snapshotMetric) []*readPartMetric {
	if parts, ok := s.partOverrides[m]; ok {
		return parts
	}
	scoped := s.routes[partRoute{m.latest.policy.Group, m.latest.vshard}]
	out := make([]*readPartMetric, 0, len(scoped))
	for _, p := range scoped {
		if name < p.first || name > p.last {
			continue
		}
		out = append(out, &readPartMetric{part: p, readMetricState: readMetricState{PolicyIdentity: m.latest.PolicyIdentity}})
	}
	return out
}

// RetainedBytes conservatively charges directory storage plus the maximum
// bounded range cache. Shared immutable entries are charged independently by
// each pinned generation; SST and pending-arena accounting remains external.
func (s *RollupSnapshot) RetainedBytes() int64 {
	n := s.directoryBytes + s.cache.limit
	if s.bindingSet != nil {
		n += s.bindingSet.bytes
	}
	return n
}

// Metadata visits only the directory, never archive values.
func (s *RollupSnapshot) Metadata(visit func(string, RollupPolicy, RollupMetadata)) {
	_ = s.MetadataContext(context.Background(), visit)
}

// MetadataContext permits discovery to leave its publication promptly on cancel.
func (s *RollupSnapshot) MetadataContext(ctx context.Context, visit func(string, RollupPolicy, RollupMetadata)) error {
	for name, m := range s.metrics {
		if err := ctx.Err(); err != nil {
			return err
		}
		policy, meta := m.latest.metadataForName(name)
		visit(name, policy, meta)
	}
	return ctx.Err()
}

// LookupMetadata reads the immutable directory without constructing a second
// all-name map in each consumer generation.
func (s *RollupSnapshot) LookupMetadata(name string) (RollupPolicy, RollupMetadata, bool) {
	m := s.metrics[name]
	if m == nil {
		return RollupPolicy{}, RollupMetadata{}, false
	}
	policy, meta := m.latest.metadataForName(name)
	return policy, meta, true
}

// MountedDonorOnly reports whether metadata still belongs to the mounted
// stream. The receiver's first pending write starts its own ID and frontier.
func (s *RollupSnapshot) MountedDonorOnly(name string) bool {
	if s == nil || !s.hasMounted {
		return false
	}
	m := s.moves[s.metrics[name]]
	return m != nil && m.mounted && m.origin.Class == CopiedPart
}

// MatchesName checks a pending identity against the request's exact name.
// Sealed metadata already holds the canonical handle; pending-only identities
// compare through the dictionary's forward index without reconstructing names.
func (s *RollupSnapshot) MatchesName(name string, h *ApplicationPolicy) bool {
	if s != nil {
		if m := s.metrics[name]; m != nil && m.latest.PolicyIdentity == h {
			return true
		}
	}
	return h.matchesName(name)
}

// ScanArchive seeks only the named archive's physical interval in each part.
// A predecessor seek includes dense runs beginning before first. The same
// iterator/decoder is reused across parts; singleton records decode on the stack.
// Winners resolve by logical timestamp before retention filters. A read-side cache
// carries only immutable results and part identities across generations. New
// snapshots decode only added parts; removed parts invalidate cached authority.
func (s *RollupSnapshot) ScanArchive(ctx context.Context, name string, archive int, first, last int64, yield func(sealrollup.Record) error) error {

	if m := s.metrics[name]; m != nil && !m.latest.meta.Expired && archive > 0 && archive < len(m.latest.schema().Archives) && first >= 0 && first < last && last <= m.latest.schema().Archives[archive].Count {
		if move := s.moves[m]; move != nil && move.authority != nil && move.authority.Version < 3 {
			return s.scanLegacyMoveArchive(ctx, name, archive, first, last, func(r sealrollup.Record, _ partOrigin) error {
				r.Sample.Sequence = r.Order
				return yield(r)
			})
		}
		return s.scanWindows(ctx, name, archive, first, last, yield)
	}
	return s.scanStoredArchive(ctx, name, archive, first, last, yield)
}

// ScanArchiveSamples visits the same physical winners as ScanArchive, with
// each sample's sequence set to the winner's order.
func (s *RollupSnapshot) ScanArchiveSamples(ctx context.Context, name string, archive int, first, last int64, yield func(sealrollup.Sample) error) error {
	visit := func(record sealrollup.Record) error {
		record.Sample.Sequence = record.Order
		return yield(record.Sample)
	}
	if archive == 0 {
		return s.scanStoredArchiveRows(ctx, name, archive, first, last, visit, yield, nil, nil)
	}
	return s.ScanArchive(ctx, name, archive, first, last, visit)
}

// ScanWrappedRawArchiveSamples visits the high then low physical interval of
// a wrapped raw-archive request. Each interval keeps its normal cache entry.
func (s *RollupSnapshot) ScanWrappedRawArchiveSamples(ctx context.Context, name string, first, last int64, yield func(sealrollup.Sample) error) error {
	return s.ScanRawArchiveRender(ctx, name, first, last, true, yield, nil)
}

// ScanRawArchiveRender lets a render place unique physical slots as they are
// decoded. write returns false if the slot needs the normal winner resolver,
// in which case the caller discards the provisional output and retries without
// write. A successful streamed interval can visit disjoint parts in any order.
func (s *RollupSnapshot) ScanRawArchiveRender(ctx context.Context, name string, first, last int64, wrapped bool, yield func(sealrollup.Sample) error, write func(slot, stamp int64, bits uint64) bool) error {
	visit := func(record sealrollup.Record) error {
		record.Sample.Sequence = record.Order
		return yield(record.Sample)
	}
	if !wrapped {
		return s.scanStoredArchiveRows(ctx, name, 0, first, last, visit, yield, nil, write)
	}
	m := s.metrics[name]
	if m == nil || m.latest.meta.Expired {
		return ctx.Err()
	}
	count := m.latest.schema().Archives[0].Count
	if last <= 0 || last > first || first >= count {
		return errors.New("invalid wrapped archive range")
	}
	wrap := archiveWrapRead{lowUntil: last}
	defer wrap.release()
	if err := s.scanStoredArchiveRows(ctx, name, 0, first, count, visit, yield, &wrap, write); err != nil {
		return err
	}
	return s.scanStoredArchiveRows(ctx, name, 0, 0, last, visit, yield, &wrap, write)
}

type rollupRecoveryScratchKey struct{}

func (s *RollupSnapshot) scanStoredArchive(ctx context.Context, name string, archive int, first, last int64, yield func(sealrollup.Record) error) error {
	return s.scanStoredArchiveRows(ctx, name, archive, first, last, yield, nil, nil, nil)
}

func (s *RollupSnapshot) scanStoredArchiveRows(ctx context.Context, name string, archive int, first, last int64, yield func(sealrollup.Record) error, samples func(sealrollup.Sample) error, wrap *archiveWrapRead, write func(slot, stamp int64, bits uint64) bool) error {
	m := s.metrics[name]
	if m == nil || m.latest.meta.Expired || first >= last {
		return ctx.Err()
	}
	if archive < 0 || archive >= len(m.latest.schema().Archives) || first < 0 || last > m.latest.schema().Archives[archive].Count {
		return errors.New("invalid archive range")
	}
	return s.scanArchiveRows(ctx, name, archive, first, last, func(record sealrollup.Record, _ partOrigin) error {
		record.Sample.Sequence = record.Order
		return yield(record)
	}, samples, wrap, write)
}

// scanArchiveParts resolves immutable parts without applying move repairs. The
// move reader overlays its small repair set on this same cached range resolver.
func (s *RollupSnapshot) scanArchiveParts(ctx context.Context, name string, archive int, first, last int64, yield func(sealrollup.Record, partOrigin) error) error {
	return s.scanArchiveRows(ctx, name, archive, first, last, yield, nil, nil, nil)
}

func (s *RollupSnapshot) scanArchiveRows(ctx context.Context, name string, archive int, first, last int64, yield func(sealrollup.Record, partOrigin) error, samples func(sealrollup.Sample) error, wrap *archiveWrapRead, write func(slot, stamp int64, bits uint64) bool) error {
	m := s.metrics[name]
	// Reuse a cached full archive for covered ranges, preserving origins for
	// the move repair resolver as well as ordinary reads.
	archiveCount := m.latest.schema().Archives[archive].Count
	if first != 0 || last != archiveCount {
		s.cache.mu.Lock()
		covered := len(s.cache.entries[archiveRange{name, archive, 0, archiveCount}]) > 0
		s.cache.mu.Unlock()
		if covered {
			return s.scanArchiveParts(ctx, name, archive, 0, archiveCount, func(record sealrollup.Record, origin partOrigin) error {
				if record.Slot >= first && record.Slot < last {
					return yield(record, origin)
				}
				return nil
			})
		}
	}
	cacheKey := archiveRange{name, archive, first, last}
	move := s.moves[m]
	// Keep a small bounded history: concurrent requests can pin different
	// generations. A single latest entry forces older pins into full rescans.
	var candidates [8]*archiveResult
	s.cache.mu.Lock()
	count := copy(candidates[:], s.cache.entries[cacheKey])
	stream := write != nil && count == 0 && last-first >= RawArchiveStreamMinSlots &&
		s.opened == nil && s.cache.firstStream(cacheKey)
	s.cache.mu.Unlock()
	var cached *archiveResult
	partList := s.metricParts(name, m)
	if stream {
		if err := s.eachPartRecordRuns(ctx, name, m, partList, archive, first, last, false, nil, nil, wrap, nil, nil, write); err != nil {
			return err
		}
		return ctx.Err()
	}
	parts := make(map[string]struct{}, len(partList))
	for _, part := range partList {
		parts[part.part.id] = struct{}{}
	}
	for _, candidate := range candidates[:count] {
		// Cache aging uses an order only inside the same original stream.
		// Changing the winning class/source invalidates that age comparison.
		if candidate.sources[0].origin != s.metricOrigin(m) {
			continue
		}
		if candidate.frontier > m.latest.meta.Frontier.Order || len(candidate.parts) > len(parts) {
			continue
		}
		if cached != nil && candidate.frontier < cached.frontier {
			continue
		}
		valid := true
		for id := range candidate.parts {
			if _, ok := parts[id]; !ok {
				valid = false
				break
			}
		}
		if valid {
			cached = candidate
		}
	}
	var cachedMetadata []metricMetadata
	if cached != nil && move != nil && move.copied {
		// Shared cache entries can outlive this snapshot. Resolve their source
		// tokens against this scan's immutable move metadata.
		var local [16]metricMetadata
		cachedMetadata = slices.Grow(local[:0], len(cached.sources))[:len(cached.sources)]
		for i, source := range cached.sources {
			cachedMetadata[i] = move.recordMetadata(m, source.origin)
		}
	}
	if cached != nil && len(cached.parts) == len(parts) {
		records, sources := cached.records, cached.sources
		latest := &m.latest.meta
		for i := range records {
			item := &records[i]
			source := &sources[item.source]
			meta := latest
			if cachedMetadata != nil {
				meta = &cachedMetadata[item.source]
			}
			if !meta.recordVisible(source.sequence, item.order) {
				continue
			}
			var err error
			if samples != nil {
				err = samples(sealrollup.Sample{Time: int64(item.time), Bits: item.bits, Sequence: item.order})
			} else {
				err = yield(item.record(archive, source.sequence), source.origin)
			}
			if err != nil {
				return err
			}
		}
		return ctx.Err()
	}
	// The cached winners and each added part contribute ordered slot runs.
	// All rows from one part share its origin and sequence. Keep both out of
	// the growing candidate slice so large adjacent ranges fit in the cache.
	collector := archiveCandidates{sources: []archiveSource{{origin: s.metricOrigin(m)}}}
	if s.cache.limit == 0 {
		// Copied recovery uses a private, one-owner context. Reuse its
		// sort buffer across archives and release it with that context.
		if scratch, ok := ctx.Value(rollupRecoveryScratchKey{}).(*[]slotCandidate); ok {
			collector.rows, *scratch = (*scratch)[:0], nil
			defer func() {
				if cap(collector.rows) > cap(*scratch) {
					*scratch = collector.rows[:0]
				}
			}()
		}
	}
	var localEnds [32]int
	runEnds := localEnds[:0]
	finishRun := func() {
		found := collector.rows
		end := len(found)
		if len(runEnds) != 0 {
			prev := runEnds[len(runEnds)-1]
			if prev == end {
				return
			}
			if found[prev-1].slot() <= found[prev].slot() {
				runEnds[len(runEnds)-1] = end
				return
			}
		}
		if end != 0 {
			runEnds = append(runEnds, end)
		}
	}
	if cached != nil {
		for _, item := range cached.records {
			source := cached.sources[item.source]
			meta := &m.latest.meta
			if cachedMetadata != nil {
				meta = &cachedMetadata[item.source]
			}
			if meta.recordVisible(source.sequence, item.order) {
				dst, index := collector.reserve(source, 1)
				item.source = index
				dst[0] = item
				collector.rows = collector.rows[:len(collector.rows)+1]
			}
		}
	}
	var skip func(*readPartMetric) bool
	if cached != nil {
		skip = func(part *readPartMetric) bool { _, ok := cached.parts[part.part.id]; return ok }
	}
	if err := s.eachPartRecordRuns(ctx, name, m, partList, archive, first, last, false, skip, finishRun, wrap, &collector, nil, nil); err != nil {
		return err
	}
	finishRun()
	found, sources := collector.rows, collector.sources
	if len(runEnds) > 1 {
		mergeArchiveRuns(found, runEnds, collector.mergeScratch)
	}
	winners, err := reduceArchiveWinners(found, sources, archive)
	if err != nil {
		return err
	}
	frontier, revision := m.latest.meta.Frontier.Order, m.latest.meta.Revision
	bytes := int64(256+len(name)) + int64(cap(sources))*int64(unsafe.Sizeof(archiveSource{}))
	for _, source := range sources {
		bytes += int64(len(source.origin.Stream))
	}
	for id := range parts {
		bytes += int64(64 + len(id))
	}
	recordBytes := int64(unsafe.Sizeof(slotCandidate{}))
	// Keep the scan allocation when the cache can retain it. A heavily
	// superseded or nearly full archive may fit only after trimming slack.
	if bytes+int64(cap(winners))*recordBytes > s.cache.limit &&
		bytes+int64(len(winners))*recordBytes <= s.cache.limit {
		winners = append(make([]slotCandidate, 0, len(winners)), winners...)
	}
	result := &archiveResult{sources: sources, frontier: frontier, revision: revision, parts: parts, records: winners, bytes: bytes + int64(cap(winners))*recordBytes}
	s.cache.mu.Lock()
	if result.bytes <= s.cache.limit {
		entries := s.cache.entries[cacheKey]
		duplicate := false
		for _, old := range entries {
			if old.sources[0].origin == result.sources[0].origin && old.frontier == result.frontier && old.revision == result.revision && len(old.parts) == len(parts) {
				duplicate = true
				for id := range old.parts {
					if _, ok := parts[id]; !ok {
						duplicate = false
						break
					}
				}
				if duplicate {
					break
				}
			}
		}
		if !duplicate {
			if len(entries) == len(candidates) {
				s.cache.bytes -= entries[0].bytes
				s.cache.count--
				entries = entries[1:]
				s.cache.entries[cacheKey] = entries
			}
			// FIFO over at most 64 entries; no unbounded LRU or generation chain.
			for s.cache.count >= rollupReadCacheEntries || s.cache.bytes+result.bytes > s.cache.limit {
				var oldestKey archiveRange
				oldestIndex := -1
				oldestAge := ^uint64(0)
				for k, es := range s.cache.entries {
					for i, e := range es {
						if e.age < oldestAge {
							oldestKey, oldestIndex, oldestAge = k, i, e.age
						}
					}
				}
				if oldestIndex < 0 {
					break
				}
				es := s.cache.entries[oldestKey]
				s.cache.bytes -= es[oldestIndex].bytes
				s.cache.count--
				es = append(es[:oldestIndex:oldestIndex], es[oldestIndex+1:]...)
				if len(es) == 0 {
					delete(s.cache.entries, oldestKey)
				} else {
					s.cache.entries[oldestKey] = es
				}
			}
			s.cache.clock++
			result.age = s.cache.clock
			s.cache.entries[cacheKey] = append(s.cache.entries[cacheKey], result)
			s.cache.bytes += result.bytes
			s.cache.count++
		}
	}
	s.cache.mu.Unlock()
	if samples != nil {
		for i := range result.records {
			item := &result.records[i]
			if err := samples(sealrollup.Sample{Time: int64(item.time), Bits: item.bits, Sequence: item.order}); err != nil {
				return err
			}
		}
		return ctx.Err()
	}
	for _, item := range result.records {
		source := result.sources[item.source]
		if err := yield(item.record(archive, source.sequence), source.origin); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// eachPartRecord visits the visible records of archive in physical slots
// [first, last) of every part in partList that skip does not exclude, in part
// order: each slot's per-slot winner per part, or with versions every stored
// version (kinds and Upto included).
func (s *RollupSnapshot) eachPartRecord(ctx context.Context, name string, m *snapshotMetric, partList []*readPartMetric, archive int, first, last int64, versions bool, skip func(*readPartMetric) bool, visit func(sealrollup.Record, partOrigin) error) error {
	return s.eachPartRecordRuns(ctx, name, m, partList, archive, first, last, versions, skip, nil, nil, nil, visit, nil)
}

// copiedCoverageMisses projects the part's inclusive event-time coverage onto
// the archive ring. A span of at least one rotation can contain every slot.
// Coverage without data expiry bounds may come from an older producer.
func copiedCoverageMisses(c *v2part.Coverage, a sealrollup.Archive, first, last int64) bool {
	if first == 0 && last == a.Count || c.MinExpiry == 0 || c.MinTime <= 0 ||
		c.MaxTime < c.MinTime || c.MaxTime > 1<<32-1 {
		return false
	}
	start, end := c.MinTime/a.Step, c.MaxTime/a.Step
	if end-start >= a.Count-1 {
		return false
	}
	lo, hi := start%a.Count, end%a.Count
	if lo <= hi {
		return hi < first || lo >= last
	}
	return hi < first && lo >= last
}

func (s *RollupSnapshot) eachPartRecordRuns(ctx context.Context, name string, m *snapshotMetric, partList []*readPartMetric, archive int, first, last int64, versions bool, skip func(*readPartMetric) bool, beginRun func(), wrap *archiveWrapRead, collect *archiveCandidates, visit func(sealrollup.Record, partOrigin) error, write func(slot, stamp int64, bits uint64) bool) error {
	retention := m.latest.schema().Archives[archive]
	archiveCount := retention.Count
	move := s.moves[m]
	if s.directory != "" {
		ctx = WithRollupDirectory(ctx, s.directory)
	}
	var shared archiveCursor
	if s.copiedLSMOnly && ctx.Value(openedPartsContext{}) == nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		it, err := s.snapshot.NewIter(nil)
		if err != nil {
			return err
		}
		shared = newHeaderCursor(it, nil)
	} else if s.opened == nil {
		// Copied and bare-fixture stores keep one merged iterator over the
		// legacy namespace and every selected file.
		selected := make(map[archivePartIdentity]bool, len(partList))
		var exact []v2part.Descriptor
		seen := make(map[v2part.Digest]bool, len(partList))
		complete := true
		for _, part := range partList {
			id := archivePartIdentity{part.part.key.Group, part.part.key.Part}
			selected[id] = true
			if d := part.part.descriptor; d != nil {
				if !seen[d.SHA256] {
					seen[d.SHA256] = true
					exact = append(exact, *d)
				}
			} else if part.part.imported == nil {
				complete = false
			}
		}
		// Legacy/copied scopes without retained descriptors keep the manifest
		// scan. Exact descriptors belong to this pinned immutable inventory.
		if !complete {
			exact = nil
		}
		it, err := newArchiveIterSelected(ctx, s.snapshot, nil, selected, exact...)
		if err != nil {
			return err
		}
		shared = it
	}
	if shared != nil {
		defer shared.Close()
	}
	// ID-keyed parts resolve the name to its dictionary ID once per routed
	// (group, vshard), not per part.
	ids := metricIDs{dict: s.identities.partDict(), known: m.latest.PolicyIdentity}
	var decoded []sealrollup.Record
	scan := func(it archiveCursor, part *readPartMetric) error {
		if beginRun != nil {
			beginRun()
		}
		origin := part.part.origin
		var seq uint64
		if b := part.part.imported; b != nil {
			// The pinned copy's descriptor covers its stored slot winners.
			// Superseded epochs and write-down markers need the version scan.
			if !versions && s.copiedLSMOnly && b.Mount == "" &&
				copiedCoverageMisses(&b.Descriptor.Coverage, retention, first, last) {
				return nil
			}
			seq = b.Descriptor.Source.Seq
		} else if d := part.part.descriptor; d != nil {
			seq = d.Source.Seq
		}
		ids := &ids
		if part.part.origin.Class == CopiedPart {
			ids = &metricIDs{known: part.PolicyIdentity}
		}
		var youngRows []sealrollup.Record
		if young := part.part.young; young != nil {
			key, ok, err := ids.key(part.part.key, v2part.ID(name))
			if err != nil || !ok {
				return err
			}
			rows, meta, found, err := young.packedMetric(youngMetricID(key.VShard, key.Local))
			if err != nil || !found {
				return err
			}
			youngRows = rows
			part.meta = compactMetadata(meta)
			if skip != nil && skip(part) {
				return nil
			}
		} else if part.meta.Frontier.Order == 0 {
			key, ok, e := ids.key(part.part.key, v2part.ID(name))
			if e != nil || !ok {
				return e
			}
			key.Archive = v2part.MetadataArchive
			key.BlockStart = 0
			key.Ordinal = 0
			encoded, e := v2part.Encode(key)
			if e != nil {
				return e
			}
			if !it.SeekGE(encoded) || !bytes.Equal(it.Key(), encoded) {
				return nil
			}
			// compactMetadata keeps no definition: decode the header only, so
			// slim rows do not rebuild one per part.
			meta, _, e := decodeRollupMetadataHeader(it.Value())
			if e != nil {
				return e
			}
			part.meta = compactMetadata(meta)
			// A skip that tests part metadata can only decide once it is loaded.
			if skip != nil && skip(part) {
				return nil
			}
		}
		meta := move.recordMetadata(m, origin)
		if !meta.recordVisible(seq, part.meta.Frontier.Order) {
			return nil
		}
		source := archiveSource{origin, seq}
		emit := func(rows []sealrollup.Record) error {
			if write != nil {
				frontier := part.meta.Frontier.Order
				// Check cancellation between groups of decoded rows, including
				// groups that emit nothing after the visibility checks.
				for start := 0; start < len(rows); start += rawArchiveRowGroup {
					if err := ctx.Err(); err != nil {
						return err
					}
					group := rows[start:min(start+rawArchiveRowGroup, len(rows))]
					for i := range group {
						row := &group[i]
						slot, order := row.Slot, row.Order
						if slot >= archiveCount || order > frontier {
							return errors.New("invalid rollup slot/frontier")
						}
						if slot < first || slot >= last || !meta.recordVisible(seq, order) {
							continue
						}
						if !write(slot, row.Sample.Time, row.Sample.Bits) {
							return ErrRawArchiveReplay
						}
					}
				}
				return nil
			}
			var dst []slotCandidate
			var sourceIndex, written int
			for i := range rows {
				decoded := &rows[i]
				if err := ctx.Err(); err != nil {
					return err
				}
				if decoded.Slot >= archiveCount || decoded.Order > part.meta.Frontier.Order {
					return errors.New("invalid rollup slot/frontier")
				}
				if decoded.Slot < first || decoded.Slot >= last || !meta.recordVisible(seq, decoded.Order) {
					continue
				}
				if collect != nil {
					if written == 0 {
						dst, sourceIndex = collect.reserve(source, len(rows)-i)
					}
					slot := uint32(decoded.Slot)
					if decoded.Correction {
						slot |= slotCorrection
					}
					candidate := &dst[written]
					candidate.bits = decoded.Sample.Bits
					candidate.order = decoded.Order
					candidate.source = sourceIndex
					candidate.time = uint32(decoded.Sample.Time)
					candidate.slotFlags = slot
					written++
					continue
				}
				record := *decoded
				if versions && s.hasCopied {
					if err := moveVersionRecord(&record, part.part.imported); err != nil {
						return err
					}
				}
				// Decoding duplicates Order in Sample.Sequence. Reuse that scalar
				// for part precedence through read/cache/merge; public scans restore it.
				record.Sample.Sequence = seq
				if err := visit(record, origin); err != nil {
					return err
				}
			}
			if written != 0 {
				collect.rows = collect.rows[:len(collect.rows)+written]
			}
			return nil
		}
		if part.part.young != nil {
			// A packed metric keeps all versions by archive and slot.
			lo := sort.Search(len(youngRows), func(i int) bool { return youngRows[i].Archive >= archive })
			hi := lo + sort.Search(len(youngRows)-lo, func(i int) bool { return youngRows[lo+i].Archive > archive })
			rows := youngRows[lo:hi]
			if !versions {
				rows = v2part.SlotWinners(rows[:0], rows)
			}
			return emit(rows)
		}
		key, ok, err := ids.key(part.part.key, v2part.ID(name))
		if err != nil || !ok {
			return err
		}
		key.Archive = uint32(archive)
		key.BlockStart = first
		lower, err := v2part.Encode(key)
		if err != nil {
			return err
		}
		prefix := lower[:archivePrefixLen(lower, key.ByID)]
		summaryAllowed := len(m.latest.schema().Archives) == 1 && (part.meta.Version >= 4 || part.meta.ResetOrder == 0) && (m.latest.meta.Version >= 4 || m.latest.meta.ResetOrder == 0)
		if move != nil && move.copied {
			summaryAllowed = summaryAllowed && (meta.Version >= 4 || meta.ResetOrder == 0)
		}
		// Runs start at nonnegative physical slots. Only a nonzero lower
		// bound can be straddled by a run with an earlier key.
		var valid bool
		if first != 0 {
			valid = it.SeekLT(lower)
		}
		if !valid || !bytes.HasPrefix(it.Key(), prefix) {
			valid = it.SeekGE(lower)
		}
		var boundary *archiveWrapBlock
		if wrap != nil && first == 0 {
			boundary = wrap.block(part.part)
		}
		for valid && bytes.HasPrefix(it.Key(), prefix) {
			if err := ctx.Err(); err != nil {
				return err
			}
			key, err = v2part.DecodeKey(it.Key())
			if err != nil {
				return err
			}
			if key.BlockStart >= last {
				break
			}
			if key.Ordinal != 0 {
				return errors.New("unexpected rollup ordinal")
			}
			value := it.Value()
			if v2part.HasOrderSummary(value) && !summaryAllowed {
				return errors.New("order summary under history policy or legacy reset")
			}
			if len(value) >= 4 && bytes.Equal(value[:4], []byte{'G', 'C', 'D', 1}) {
				var records []sealrollup.Record
				switch {
				case boundary != nil && boundary.start == key.BlockStart:
					records = boundary.records
					boundary = nil
				case wrap != nil && first > 0 && key.BlockStart < wrap.lowUntil:
					records, decoded, err = wrap.decode(decoded, part.part, key, value)
				case versions:
					records, err = v2part.DecodeRecordsInto(decoded, key.Archive, key.BlockStart, value)
					decoded = records
				default:
					records, err = v2part.DecodeSlotsInto(decoded, key.Archive, key.BlockStart, value)
					decoded = records
				}
				if err != nil {
					return err
				}
				if v2part.HasOrderSummary(value) && len(records) > 0 {
					d := part.part.descriptor
					if part.part.imported != nil {
						d = &part.part.imported.Descriptor
					}
					if d != nil && (records[0].Order < d.Source.MinOrder || records[0].Order > d.Source.MaxOrder) {
						return errors.New("order summary outside source frontier")
					}
				}
				if err = emit(records); err != nil {
					return err
				}
			} else {
				record, err := sealrollup.DecodeRecord(archive, key.BlockStart, value)
				if err != nil {
					return err
				}
				if err = emit([]sealrollup.Record{record}); err != nil {
					return err
				}
			}
			valid = it.Next()
		}
		return nil
	}
	for _, part := range partList {
		if skip != nil && skip(part) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if part.part.young != nil || shared != nil {
			if err := scan(shared, part); err != nil {
				return err
			}
			continue
		}
		it, err := s.opened.partCursor(ctx, s.snapshot, archivePartIdentity{part.part.key.Group, part.part.key.Part})
		if err != nil {
			return err
		}
		if it == nil {
			continue
		}
		if err = errors.Join(scan(it, part), it.Error(), it.Close()); err != nil {
			return err
		}
	}
	if shared != nil {
		if err := shared.Error(); err != nil {
			return err
		}
	}
	return nil
}

// Records resolves the canonical full state needed by pending rollup planning.
// Render without pending data uses ScanArchive directly and avoids this work.
func (s *RollupSnapshot) Records(ctx context.Context, name string) ([]sealrollup.Record, error) {
	var records []sealrollup.Record
	if err := s.scanRecords(ctx, name, func(r sealrollup.Record) error {
		records = append(records, r)
		return nil
	}); err != nil {
		return nil, err
	}
	return records, nil
}

func (s *RollupSnapshot) scanRecords(ctx context.Context, name string, yield func(sealrollup.Record) error) error {
	m := s.metrics[name]
	if m == nil {
		return nil
	}
	for archive, a := range m.latest.schema().Archives {
		if err := s.ScanArchive(ctx, name, archive, 0, a.Count, yield); err != nil {
			return err
		}
	}
	return nil
}

// readRollupPart decodes metadata only for one newly visible routed part.
func readRollupPart(ctx context.Context, it *archiveIter, scope []byte, identities *PolicyCatalog) (*readPart, error) {
	if !it.SeekGE(scope) || !bytes.HasPrefix(it.Key(), scope) {
		return nil, fmt.Errorf("missing rollup part %x", scope)
	}
	id := string(scope)
	part := &readPart{origin: partOrigin{Class: LivePart}, id: id, metrics: map[string]*readPartMetric{}}
	end := v2part.PrefixEnd(scope)
	// Per-row scratch, reused across the part: the metadata key and a slim
	// row's definition only feed the seek and intern below.
	var encoded, definition []byte
	names := keyNames{dict: identities.partDict()}
	for it.Valid() && bytes.Compare(it.Key(), end) < 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key, err := v2part.DecodeKey(it.Key())
		if err != nil {
			return nil, err
		}
		key.Archive = v2part.MetadataArchive
		key.BlockStart = 0
		key.Ordinal = 0
		// A decoded key re-encodes to itself; only the tail (archive,
		// physical slot, ordinal) differs in the metadata key.
		raw := it.Key()
		tail := partKeyTail(key.ByID)
		encoded = appendEnvelopeKey(encoded[:0], raw, tail)
		// Most new metrics have one archive row immediately before metadata.
		// One Next avoids rebuilding the merging iterator for that common case.
		if !bytes.Equal(it.Key(), encoded) {
			it.Next()
		}
		if (!it.Valid() || !bytes.Equal(it.Key(), encoded)) && (!it.SeekGE(encoded) || !bytes.Equal(it.Key(), encoded)) {
			return nil, fmt.Errorf("missing rollup metadata for %s (ID %d)", key.Metric, key.Local)
		}
		meta, slim, err := decodeRollupMetadataHeader(it.Value())
		if err == nil {
			err = names.resolve(&key)
		}
		if err != nil {
			return nil, err
		}
		if err := part.addMetric(identities, key, meta, slim, &definition); err != nil {
			return nil, err
		}
		// The tail is archive, physical slot and (GCP3) ordinal.
		it.Next()
		if it.Valid() && bytes.HasPrefix(it.Key(), encoded[:len(encoded)-tail]) {
			return nil, errors.New("unexpected keys after rollup metadata")
		}
	}
	part.bytes = int64(unsafe.Sizeof(readPart{}) + uintptr(len(scope)) + 64)
	return part, it.Error()
}

// OpenCopiedRollupSnapshot prepares the copied directory for an initial reader
// publication. Stores without copied parts keep their ordinary exact views.
func OpenCopiedRollupSnapshot(ctx context.Context, snapshot *pebble.Snapshot, identities *PolicyCatalog, cacheLimit int64) (*RollupSnapshot, error) {
	copied, err := snapshotHasCopiedParts(snapshot)
	if err != nil || !copied {
		return nil, err
	}
	if identities == nil {
		identities = &PolicyCatalog{}
	}
	return newCopiedRollupSnapshot(ctx, snapshot, nil, identities, cacheLimit)
}

// MatchesCopiedSnapshot reports whether the copied directory uses the same
// pinned authority and part bindings.
func (s *RollupSnapshot) MatchesCopiedSnapshot(snapshot *pebble.Snapshot) bool {
	return s != nil && s.hasCopied && s.snapshot == snapshot
}

func (p *readPart) addMetric(identities *PolicyCatalog, key v2part.Key, meta RollupMetadata, slim bool, definition *[]byte) error {
	h, err := identities.readIdentity(meta, slim, key, definition)
	if err != nil {
		return err
	}
	name := string(key.Metric)
	if len(p.metrics) == 0 {
		p.key = key
		p.key.Metric, p.key.Local = "", 0
		p.first, p.last = name, name
	} else {
		p.first, p.last = min(p.first, name), max(p.last, name)
	}
	p.metrics[name] = &readPartMetric{part: p, readMetricState: readMetricState{PolicyIdentity: h, meta: compactMetadata(meta)}}
	return nil
}

func newCopiedRollupSnapshot(ctx context.Context, snapshot *pebble.Snapshot, prior *RollupSnapshot, identities *PolicyCatalog, cacheLimit ...int64) (*RollupSnapshot, error) {
	limit := int64(rollupReadCacheBytes)
	if len(cacheLimit) > 0 {
		limit = max(0, min(limit, cacheLimit[0]))
	}
	directory, _ := ctx.Value(archiveDirectoryContext{}).(string)
	// A repeated read of the pinned snapshot has the same part bindings and
	// move authority. Reuse its resolved catalog instead of walking every scope.
	if prior != nil && prior.hasCopied && prior.snapshot == snapshot && prior.identities == identities &&
		prior.directory == directory && prior.cache.limit == limit {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return prior, nil
	}
	out := &RollupSnapshot{hasCopied: true, identities: identities, partOverrides: map[*snapshotMetric][]*readPartMetric{}, snapshot: snapshot, directory: directory, parts: map[string]*readPart{}, metrics: map[string]*snapshotMetric{}, moves: map[*snapshotMetric]*snapshotMove{}, routes: map[partRoute][]*readPart{}, sourceIdentities: map[partOrigin]*PolicyCatalog{}}
	if prior != nil && prior.cache != nil && prior.cache.limit == limit {
		out.cache = prior.cache
	} else {
		out.cache = &RollupReadCache{entries: map[archiveRange][]*archiveResult{}, limit: limit}
	}
	selected := map[string]v2part.Descriptor{}
	retired, err := loadMoveRetirements(snapshot)
	if err != nil {
		return nil, err
	}
	out.hasRetirements = len(retired) != 0
	inventory, _, err := rollupInventory(ctx, snapshot, nil, nil, retired, selected)
	if err != nil {
		return nil, err
	}
	out.copiedLSMOnly = len(inventory) == 0
	// Copy authority is per physical part. Several virtual-shard scopes
	// in this snapshot can share the same descriptor and donor dictionary.
	imports := map[v2part.Scope]*partImport{}
	for _, prefix := range partKeyRanges {
		it, err := newArchiveIter(ctx, snapshot, &pebble.IterOptions{LowerBound: prefix, UpperBound: v2part.PrefixEnd(prefix)})
		if err != nil {
			return nil, err
		}
		defer it.Close()
		for valid := it.First(); valid; {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			key, err := v2part.DecodeKey(it.Key())
			if err != nil {
				return nil, err
			}
			scope, err := scopePrefix(key.Group, key.VShard, key.Partition, key.ByID)
			if err != nil {
				return nil, err
			}
			scope = append(scope, key.Part[:]...)
			if retired.contains(key.Group, key.VShard) {
				valid = it.SeekGE(v2part.PrefixEnd(scope))
				continue
			}
			scopeID := string(scope)
			var part *readPart
			if prior != nil {
				part = prior.parts[scopeID]
			}
			if part != nil && part.metrics == nil {
				part = nil
			}
			if part == nil {
				part = &readPart{id: scopeID, key: key, metrics: map[string]*readPartMetric{}}
				part.key.Metric, part.key.Local = "", 0
				physical := v2part.Scope{Group: key.Group, Partition: key.Partition, Part: key.Part}
				binding, found := imports[physical]
				if !found {
					binding, err = readPartImport(snapshot, key)
					if err != nil {
						return nil, err
					}
					imports[physical] = binding
				}
				origin := binding.origin()
				if origin.Class == hiddenPart {
					valid = it.SeekGE(v2part.PrefixEnd(scope))
					continue
				}
				part.imported = binding
				if d, ok := selected[scopeID]; ok {
					part.descriptor = &d
				}
				part.origin = origin
				end := v2part.PrefixEnd(scope)
				for it.Valid() && bytes.Compare(it.Key(), end) < 0 {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
					key, err = v2part.DecodeKey(it.Key())
					if err != nil {
						return nil, err
					}
					if origin.Class == CopiedPart {
						if err = part.imported.Dictionary.resolve(&key); err != nil {
							return nil, err
						}
					} else {
						if name, e := keyName(key, identities.partDict(), nil); e != nil {
							return nil, e
						} else {
							key.Metric = name
						}
					}
					key.Archive = v2part.MetadataArchive
					key.BlockStart = 0
					key.Ordinal = 0
					encoded := appendEnvelopeKey(nil, it.Key(), partKeyTail(key.ByID))
					if !it.SeekGE(encoded) || !bytes.Equal(it.Key(), encoded) {
						return nil, fmt.Errorf("missing rollup metadata for %s", key.Metric)
					}
					if binding != nil && binding.Owners > 0 && int(v2part.Route(key.Metric))%binding.Owners != binding.Owner {
						it.SeekGE(v2part.PrefixEnd(encoded[:len(encoded)-partKeyTail(key.ByID)]))
						continue
					}
					meta, decodeErr := DecodeRollupMetadata(key.Metric, key.Group, it.Value())
					if err = decodeErr; err != nil {
						return nil, err
					}
					state, err := out.copiedMetric(part, key, meta, prior)
					if err != nil {
						return nil, err
					}
					name := string(key.Metric)
					if part.first == "" || name < part.first {
						part.first = name
					}
					if name > part.last {
						part.last = name
					}
					part.metrics[name] = &readPartMetric{part: part, readMetricState: state}
					// The last 16 bytes are archive, physical slot and ordinal.
					it.SeekGE(v2part.PrefixEnd(encoded[:len(encoded)-partKeyTail(key.ByID)]))
				}
			}
			out.parts[scopeID] = part
			out.routes[partRoute{part.key.Group, part.key.VShard}] = append(out.routes[partRoute{part.key.Group, part.key.VShard}], part)
			out.directoryBytes += int64(unsafe.Sizeof(readPart{}) + uintptr(len(scopeID)) + 64)
			mounted := part.imported != nil && part.imported.Mount != ""
			out.hasMounted = out.hasMounted || mounted
			for name, p := range part.metrics {
				if err := out.addCopiedMetric(name, p); err != nil {
					return nil, err
				}
			}
			part.metrics = nil

			valid = it.SeekGE(v2part.PrefixEnd(scope))
		}
		if err = it.Error(); err != nil {
			return nil, err
		}
	}
	out.directoryBytes += int64(len(out.metrics)) * int64(unsafe.Sizeof(snapshotMetric{})+64+256)
	if err := out.loadMoveAuthorities(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *RollupSnapshot) copiedMetric(part *readPart, key v2part.Key, meta RollupMetadata, prior *RollupSnapshot) (readMetricState, error) {
	catalog := s.sourceIdentities[part.origin]
	if catalog == nil && prior != nil {
		catalog = prior.sourceIdentities[part.origin]
	}
	if catalog == nil {
		catalog = &PolicyCatalog{numericSlots: make(map[uint64]int)}
	}
	s.sourceIdentities[part.origin] = catalog
	// A donor's packed ID names its group by the donor's index.
	if IsPackedID(meta.ID) {
		gi, _, _ := UnpackID(meta.ID)
		if err := catalog.placeGroup(gi, key.Group); err != nil {
			return readMetricState{}, err
		}
	}
	h, err := catalog.intern(meta.ID, string(key.Metric), meta.Policy)
	if err != nil {
		return readMetricState{}, err
	}
	if key.ByID {
		h.dictID.Store(key.Local + 1)
	}
	policy := h.rollupPolicy()
	if (meta.Version < 1 || meta.Version > 4) || meta.ID == 0 || meta.Frontier.Order == 0 || policy.Name != key.Metric || policy.Group != key.Group {
		return readMetricState{}, errors.New("invalid rollup metadata")
	}
	if (meta.Version == 1 && (meta.ResetOrder != 0 || meta.Expired)) || meta.Version < 4 && meta.ResetOrder > meta.Frontier.Order || (meta.Expired && meta.Version < 4 && meta.ResetOrder != meta.Frontier.Order) {
		return readMetricState{}, errors.New("invalid rollup reset frontier")
	}
	if h.policy.prepared.Digest() != meta.Frontier.Policy {
		return readMetricState{}, errors.New("rollup policy/frontier mismatch")
	}
	return readMetricState{PolicyIdentity: h, meta: compactMetadata(meta)}, nil
}

func (s *RollupSnapshot) addCopiedMetric(name string, p *readPartMetric) error {
	m := s.metrics[name]
	if m == nil {
		m = &snapshotMetric{latest: p.readMetricState}
		s.moves[m] = &snapshotMove{origin: p.part.origin, origins: map[partOrigin]sourceMetadata{}}
		s.metrics[name] = m
	}
	s.partOverrides[m] = append(s.partOverrides[m], p)
	if m.latest.policy.Group != p.policy.Group || !bytes.Equal(m.latest.definitionBytes(), p.definitionBytes()) {
		return errors.New("inconsistent rollup identity/policy")
	}
	s.moves[m].copied = s.moves[m].copied || p.part.origin.Class == CopiedPart
	if p.part.imported != nil && p.part.imported.Mount != "" {
		s.moves[m].mounted = true
	}
	old, seen := s.moves[m].origins[p.part.origin]
	if seen && old.ID != p.id {
		return errors.New("source changed numeric metric identity")
	}
	if !seen || p.meta.after(old.metricMetadata) {
		s.moves[m].origins[p.part.origin] = sourceMetadata{ID: p.id, metricMetadata: p.meta}
	}
	newer, err := newerSource(p.part.origin, p.meta.Frontier.Order, s.moves[m].origin, m.latest.meta.Frontier.Order)
	if err != nil {
		return err
	}
	if newer || (p.part.origin == s.moves[m].origin && p.meta.Frontier.Order == m.latest.meta.Frontier.Order && p.meta.after(m.latest.meta)) {
		m.latest, s.moves[m].origin = p.readMetricState, p.part.origin
	}
	return nil
}

// Resets are source-local counters too. A receiver reset also masks all donor
// history, since every imported part precedes every local lifecycle event.
func (move *snapshotMove) recordMetadata(m *snapshotMetric, origin partOrigin) metricMetadata {
	if move == nil || !move.copied {
		return m.latest.meta
	}
	if move.origin.Class == LivePart && origin.Class == CopiedPart && m.latest.meta.ResetOrder != 0 {
		return metricMetadata{Expired: true}
	}
	return move.origins[origin].metricMetadata
}

func (meta *metricMetadata) recordVisible(seq, order uint64) bool {
	return !meta.Expired && !meta.beforeReset(seq, order)
}

// The scan and its cache store only raw winners. The range identifies the
// archive, the decoder validates 32-bit timestamps, and a slot fits in 31 bits.
const slotCorrection = uint32(1 << 31)

type slotCandidate struct {
	bits, order     uint64
	source          int
	time, slotFlags uint32
}

func (c slotCandidate) slot() int64 {
	return int64(c.slotFlags &^ slotCorrection)
}

func (c slotCandidate) record(archive int, sequence uint64) sealrollup.Record {
	return sealrollup.Record{Delta: sealrollup.Delta{Archive: archive, Slot: c.slot(), Order: c.order,
		Sample: sealrollup.Sample{Time: int64(c.time), Bits: c.bits, Sequence: sequence}}, Correction: c.slotFlags&slotCorrection != 0}
}

type archiveCandidates struct {
	rows, mergeScratch []slotCandidate
	sources            []archiveSource
	sourceIndex        int
}

// reserve exposes a writable span without adding it to the candidate list.
func (c *archiveCandidates) reserve(source archiveSource, n int) ([]slotCandidate, int) {
	if c.sources[c.sourceIndex] != source {
		c.sourceIndex = slices.Index(c.sources, source)
		if c.sourceIndex < 0 {
			c.sourceIndex = len(c.sources)
			c.sources = append(c.sources, source)
		}
	}
	if n > cap(c.rows)-len(c.rows) {
		// The old backing array can buffer a merge run.
		c.mergeScratch = c.rows
		c.rows = slices.Grow(c.rows, n)
	}
	return c.rows[len(c.rows) : len(c.rows)+n], c.sourceIndex
}

// Merge adjacent runs in balanced passes. Buffer only the smaller side so the
// caller keeps the original backing array and capacity for its cache entry.
func mergeArchiveRuns(rows []slotCandidate, ends []int, scratch []slotCandidate) {
	var small [16]slotCandidate
	if cap(scratch) < len(small) {
		scratch = small[:]
	}
	for width := 1; width < len(ends); width *= 2 {
		for right := width; right < len(ends); right += 2 * width {
			start := 0
			if right > width {
				start = ends[right-width-1]
			}
			mid, end := ends[right-1], ends[min(right+width, len(ends))-1]
			if rows[mid-1].slot() <= rows[mid].slot() {
				continue
			}
			size := min(mid-start, end-mid)
			scratch = slices.Grow(scratch[:0], size)[:size]
			mergeArchiveRunPair(rows[start:mid], rows[mid:end], rows[start:end], scratch)
		}
	}
}

func mergeArchiveRunPair(left, right, rows, scratch []slotCandidate) {
	if len(left) == 0 || len(right) == 0 {
		return
	}
	disjoint := right[len(right)-1].slot() < left[0].slot()
	if len(left) <= len(right) {
		copy(scratch, left)
		if disjoint {
			copy(rows, right)
			copy(rows[len(right):], scratch)
			return
		}
		// Probe the fourth row before searching for a winning prefix.
		takePrefix := func(dst, run []slotCandidate, limit int64) int {
			if len(run) < 4 || run[3].slot() > limit {
				dst[0] = run[0]
				return 1
			}
			n := 4 + sort.Search(len(run)-4, func(i int) bool {
				return run[i+4].slot() > limit
			})
			return copy(dst, run[:n])
		}
		i, j, dst := 0, 0, 0
		for i < len(scratch) && j < len(right) {
			leftSlot, rightSlot := scratch[i].slot(), right[j].slot()
			var n int
			if leftSlot <= rightSlot {
				n = takePrefix(rows[dst:], scratch[i:], rightSlot)
				i += n
			} else {
				n = takePrefix(rows[dst:], right[j:], leftSlot-1)
				j += n
			}
			dst += n
		}
		copy(rows[dst:], scratch[i:])
		return
	}
	copy(scratch, right)
	if disjoint {
		copy(rows[len(right):], left)
		copy(rows, scratch)
		return
	}
	// Write from the end when the right run is buffered. On equal slots take
	// right first so rows from the left still precede rows from the right.
	takeSuffix := func(dst, run []slotCandidate, limit int64) int {
		last := len(run) - 1
		if len(run) < 4 || run[last-3].slot() <= limit {
			dst[len(dst)-1] = run[last]
			return 1
		}
		start := sort.Search(len(run)-4, func(i int) bool {
			return run[i].slot() > limit
		})
		n := len(run) - start
		return copy(dst[len(dst)-n:], run[start:])
	}
	i, j, dst := len(left), len(scratch), len(rows)
	for i > 0 && j > 0 {
		leftSlot, rightSlot := left[i-1].slot(), scratch[j-1].slot()
		var n int
		if leftSlot > rightSlot {
			n = takeSuffix(rows[:dst], left[:i], rightSlot)
			i -= n
		} else {
			n = takeSuffix(rows[:dst], scratch[:j], leftSlot-1)
			j -= n
		}
		dst -= n
	}
	copy(rows[:dst], scratch[:j])
}

// Keep unique ranges in place until the first tie, then compact the remaining
// unique ranges in bulk. Resolve ties in input order before publishing the entry.
func reduceArchiveWinners(rows []slotCandidate, sources []archiveSource, archive int) ([]slotCandidate, error) {
	start, write := 0, 0
	for i := 1; i < len(rows); i++ {
		slot := rows[i].slot()
		if rows[i-1].slot() != slot {
			continue
		}
		write += copy(rows[write:], rows[start:i-1])
		winner := rows[i-1]
		for {
			c := rows[i]
			currentSource, bestSource := sources[c.source], sources[winner.source]
			current, best := c.record(archive, currentSource.sequence), winner.record(archive, bestSource.sequence)
			newer, err := newerOrigin(currentSource.origin, current, bestSource.origin, best)
			if err != nil {
				return nil, err
			}
			if newer {
				winner = c
			} else if c.source == winner.source && c.time == winner.time && c.order == winner.order && c.bits != winner.bits {
				return nil, errors.New("conflicting rollup replacement order")
			}
			i++
			if i == len(rows) || rows[i].slot() != slot {
				break
			}
		}
		rows[write] = winner
		write++
		start = i
	}
	if start == 0 {
		return rows, nil
	}
	write += copy(rows[write:], rows[start:])
	return rows[:write], nil
}

func (s *RollupSnapshot) metricOrigin(m *snapshotMetric) partOrigin {
	if s.moves[m] == nil {
		return partOrigin{Class: LivePart}
	}
	return s.moves[m].origin
}
