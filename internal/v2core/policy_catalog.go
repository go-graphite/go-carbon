package v2core

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/go-graphite/go-carbon/internal/namefp"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2dict"
	partsformat "github.com/go-graphite/go-carbon/internal/v2part"
)

// PolicyIdentity references a dictionary name and one shared schema/key prefix.
// Before its first dictionary append, it owns the immutable admission name.
// Journal and part boundaries reconstruct the original canonical definition.
type PolicyIdentity struct {
	catalog *PolicyCatalog
	id      uint64
	policy  policyName
	name    atomic.Pointer[byte]
	nameLen uint32
	vshard  uint16
	plain   bool
	// ownerSlot is a seal planner's hint: 1 + the owner-local slot install
	// gave this name, 0 when none. It sits in padding (0 B per name). Planners
	// sharing the identity (adoption) overwrite it, so it is only a hint:
	// readers confirm ids[slot] == id and fall back to the owner's fingerprint table.
	ownerSlot atomic.Uint32
	// route is namefp.Route(name)>>32, the second fingerprint half. It takes
	// the struct from 56 B to 64 B, and both round up to Go's 64 B size class,
	// so it costs 0 B of heap per name.
	route uint32
	// dictID is 1 + the name's ID in the store dictionary (ID-keyed parts)
	// once a seal or a read resolved it, 0 before. It fills the padding after
	// route (0 B per name) and outlives the planner's per-owner state, so a
	// name is appended to the dictionary once per process and cold reads
	// resolve its bytes there. An expired name still owns its dictionary ID.
	dictID atomic.Uint32
	// slot is this process's dense head row ID for a packed identity, from
	// 1, 0 for a NumericID identity (whose row ID is its ID). It fills the
	// padding after dictID (0 B per name), keeps pending rows at 16 B and
	// maps back to the identity through the dense ID directory.
	slot uint32
	// nameHash is namefp.Hash(name), computed once at intern time while the name
	// bytes are hot, so readers index names without touching them.
	nameHash uint64
}

// Definitions belong to the catalog epoch, rather than a name.
// Only the name and numeric identity vary between handles.
type policyDefinition struct {
	suffix   []byte
	prepared *sealrollup.Prepared
	Group    partsformat.Group
	// dictPolicy is the store dictionary's index of suffix once interned
	// (dict_admission.go), 0 before.
	dictPolicy atomic.Uint32
}

type policyIDPage [1024]atomic.Pointer[PolicyIdentity]

// The normal numeric-ID space uses a small, geometrically grown directory.
// Only creation takes the mutex; published directory entries are atomic and
// never removed. Overflow IDs keep the sparse map rather than reserving holes.
type policyIDPages struct {
	pages []atomic.Pointer[policyIDPage]
}

const denseIDPages = 1 << 20 // one billion IDs; at most 8 MiB of directory

// PolicyCatalog is scoped to one journal epoch. Published pages and handles are
// immutable. The ordinary paged directory is read without a mutex.
type PolicyCatalog struct {
	pages   atomic.Pointer[policyIDPages]
	pagesMu sync.Mutex
	ids     sync.Map // sparse overflow pages for IDs at or above 2^30
	// Copied parts carry another store's numeric IDs, which can span the
	// entire ID space even when only a few names were copied. Index those
	// IDs by occupied slot. pagesMu guards the index and its handles.
	numericSlots   map[uint64]int // immutable map reference, one-based slots
	numericHandles []*PolicyIdentity
	definitions    sync.Map // canonical suffix -> *policyDefinition
	shards         [partsformat.VirtualShards]atomic.Pointer[policyCatalogShard]
	// dict is the store name dictionary that ID-keyed parts resolve through
	// (id_keys.go); nil while the store writes name-keyed parts only.
	dict atomic.Pointer[v2dict.Dict]
	// packed holds identities under packed dictionary IDs (packed_id.go),
	// dense per (group, vshard).
	packed packedPages
	// rowPages numbers packed pages in creation order (from 1): a packed
	// identity's row slot is page number<<8 | dictionary ID&255 (rowID). It
	// is apart from the NumericID pages, so a durable NumericID lookup never
	// resolves a slot. rowCount is the last number; pagesMu guards it.
	rowPages [maxRowPages >> 12]atomic.Pointer[rowPageChunk]
	rowCount uint64
}
type policyCatalogShard struct {
	mu        sync.Mutex
	schemas   map[[32]byte]*sealrollup.Prepared
	encodings map[string]*policyDefinition
}

// Definition returns a caller-owned copy of the canonical journal definition.
// Registered batches retain the shared identity until a reader needs its bytes.
func (h *PolicyIdentity) Definition() []byte { return h.definitionBytes() }

// NameHash returns the cached process-local 64-bit hash of Name.
func (h *PolicyIdentity) NameHash() uint64 { return h.nameHash }

// fingerprint identifies the name without reading its bytes.
func (h *PolicyIdentity) fingerprint() namefp.Fingerprint {
	return namefp.Fingerprint{Hash: h.nameHash, Route: h.route}
}

// Name returns the immutable registered metric name without encoding its policy.
func (h *PolicyIdentity) Name() string {
	if p := h.name.Load(); p != nil {
		return unsafe.String(p, int(h.nameLen))
	}
	var buf [256]byte
	name, _, ok := h.catalog.partDict().LookupID(string(h.policy.Group), h.vshard, h.dictID.Load()-1, buf[:0])
	if !ok {
		panic("v2core: identity lost its dictionary name")
	}
	return string(name)
}

func (h *PolicyIdentity) metricName() partsformat.ID { return partsformat.ID(h.Name()) }

// withName retains immutable, owned bytes only until the dictionary owns them.
func (h *PolicyIdentity) withName(name string) *PolicyIdentity {
	h.nameLen = uint32(len(name))
	h.name.Store(unsafe.StringData(name))
	return h
}

// rememberDictID publishes the reference before releasing the admission bytes.
// A reader that loaded the old pointer keeps those bytes alive on its stack.
func (h *PolicyIdentity) rememberDictID(id uint32) {
	h.dictID.Store(id + 1)
	if c := h.catalog; c.partDict() != nil {
		if h.slot != 0 && id == uint32(h.id) {
			// publish installed the page before exposing the identity.
			p := c.rowPage(uint64(h.slot >> 8))
			p.dictBound[id>>6&3].Or(uint64(1) << (id & 63))
		}
		h.name.Store(nil)
	}
}

// definitionBytes reconstructs the unchanged canonical journal/part encoding.
// Ordinary routing and registered application lookup need only the handle.
func (h *PolicyIdentity) definitionBytes() []byte {
	return h.appendDefinition(make([]byte, 0, int(h.nameLen)+len(h.policy.suffix)+16))
}

// appendDefinition writes the canonical definition directly into an owner arena.
func (h *PolicyIdentity) appendDefinition(out []byte) []byte {
	if p := h.name.Load(); p != nil {
		return h.appendDefinitionName(out, unsafe.String(p, int(h.nameLen)))
	}
	if !h.plain {
		return h.appendDefinitionName(out, h.Name())
	}
	// Decode into the caller's arena rather than allocating a temporary name.
	out = append(out, `{"Name":"`...)
	out, _, ok := h.catalog.partDict().LookupID(string(h.policy.Group), h.vshard, h.dictID.Load()-1, out)
	if !ok {
		panic("v2core: identity lost its dictionary name")
	}
	return append(out, h.policy.suffix...)
}

// appendDefinitionName reuses a name already validated by a directory or scan.
func (h *PolicyIdentity) appendDefinitionName(out []byte, name string) []byte {
	out = append(out, `{"Name":"`...)
	if h.plain {
		out = append(out, name...)
	} else {
		encoded, _ := json.Marshal(name)
		out = append(out, encoded[1:len(encoded)-1]...)
	}
	return append(out, h.policy.suffix...)
}
func (h *PolicyIdentity) definitionEqual(raw []byte) bool {
	if !h.plain {
		return bytes.Equal(h.definitionBytes(), raw)
	}
	const prefix = `{"Name":"`
	n := len(prefix) + int(h.nameLen)
	return len(raw) == n+len(h.policy.suffix) && bytes.HasPrefix(raw, []byte(prefix)) && h.matchesNameBytes(raw[len(prefix):n]) && bytes.Equal(raw[n:], h.policy.suffix)
}

// matchesName checks exact dictionary bytes through its forward index. Reverse
// lookup would decompress and allocate the same name again during recovery.
func (h *PolicyIdentity) matchesName(name string) bool {
	return h.matchesNameBytes([]byte(name))
}

func (h *PolicyIdentity) matchesNameBytes(name []byte) bool {
	if len(name) != int(h.nameLen) {
		return false
	}
	if p := h.name.Load(); p != nil {
		return bytes.Equal(name, unsafe.Slice(p, int(h.nameLen)))
	}
	// The entry may be deleted (an expired name): its ID still names these
	// bytes.
	e, ok := h.catalog.partDict().Lookup(string(h.policy.Group), h.vshard, name)
	return ok && e.ID+1 == h.dictID.Load()
}

func newPolicyDefinition(p RollupPolicy, raw []byte, prepared *sealrollup.Prepared) *policyDefinition {
	name, _ := json.Marshal(string(p.Name))
	suffix := bytes.Clone(raw[len(`{"Name":`)+len(name)-1:])
	return &policyDefinition{suffix: suffix, prepared: prepared, Group: p.Group}
}

func (h *PolicyIdentity) initIdentity(c *PolicyCatalog, id uint64, name string, def *policyDefinition, vshard uint16, plain bool) *PolicyIdentity {
	h.catalog = c
	h.id = id
	h.policy = policyName{def}
	h.plain = plain
	h.vshard = vshard
	h.nameHash = namefp.Hash(name)
	h.route = uint32(namefp.Route(name) >> 32)
	return h.withName(name)
}

func detachedPolicy(id uint64, p RollupPolicy, raw []byte, prepared *sealrollup.Prepared) *PolicyIdentity {
	return new(PolicyIdentity).initIdentity(nil, id, string(p.Name), newPolicyDefinition(p, raw, prepared), partsformat.Route(p.Name), canonicalNameEnd(raw) > 0)
}

func policyIdentityMatches(old *PolicyIdentity, name string, definition []byte) (*PolicyIdentity, error) {
	if !old.definitionEqual(definition) {
		return nil, errors.New("stored rollup policy changed")
	}
	if name != "" {
		// The canonical definition already checked these bytes against the
		// dictionary. Compare the supplied name to them without a second lookup.
		matches := false
		if old.plain {
			matches = bytes.Equal([]byte(name), definition[len(`{"Name":"`):len(`{"Name":"`)+int(old.nameLen)])
		} else {
			matches = old.matchesName(name)
		}
		if !matches {
			return nil, errors.New("stored rollup policy changed")
		}
	}
	return old, nil
}

// errNumericWithDict refuses a catalog-derived NumericID in a store that has
// a dictionary: every name there is admitted under its packed ID
// (AdmitIdentity/PackedID), so a NumericID would give the name a second
// identity that parts read back under the packed one.
var errNumericWithDict = errors.New("v2core: NumericID in a store with a name dictionary; admit names with AdmitIdentity or PackedID")

func (c *PolicyCatalog) publishNumeric(h *PolicyIdentity) (*PolicyIdentity, error) {
	if c.partDict() != nil {
		return nil, errNumericWithDict
	}
	var old *PolicyIdentity
	if c.numericSlots != nil {
		c.pagesMu.Lock()
		if index := c.numericSlots[h.id]; index != 0 {
			old = c.numericHandles[index-1]
		} else {
			c.numericHandles = append(c.numericHandles, h)
			c.numericSlots[h.id] = len(c.numericHandles)
		}
		c.pagesMu.Unlock()
	} else {
		slot := &c.idPage(h.id>>10, true)[h.id&1023]
		if !slot.CompareAndSwap(nil, h) {
			old = slot.Load()
		}
	}
	if old == nil {
		return h, nil
	}
	return policyIdentityMatches(old, string(h.metricName()), h.definitionBytes())
}

// intern holds the construction lock for vshard and checked for an existing
// identity. Every writer of a valid packed ID must hold this same lock.
func (c *PolicyCatalog) registerIdentity(id uint64, name string, def *policyDefinition, vshard uint16, plain bool) (*PolicyIdentity, error) {
	if !IsPackedID(id) {
		return c.publishNumeric(new(PolicyIdentity).initIdentity(c, id, name, def, vshard, plain))
	}
	if !c.packedMatches(id, def.Group, vshard) {
		return nil, errors.New("v2core: packed ID names another group or vshard")
	}
	page := c.packedPage(id, true)
	if page == nil {
		return nil, errors.New("v2core: packed identity slots exhausted")
	}
	local := uint32(id)
	h := page.allocIdentity(local).initIdentity(c, id, name, def, vshard, plain)
	h.slot = page.slot | local&255
	page.publishIdentity(local)
	return h, nil
}

func (c *PolicyCatalog) intern(id uint64, name string, definition []byte) (*PolicyIdentity, error) {
	if old := c.lookup(id); old != nil {
		return policyIdentityMatches(old, name, definition)
	}
	// Routing is only a construction-lock choice, never an identity. Invalid or
	// escaped encodings still go through the complete canonical JSON oracle.
	nameEnd := canonicalNameEnd(definition)
	routeName := name
	if routeName == "" {
		if nameEnd > 0 {
			routeName = string(definition[len(`{"Name":"`):nameEnd])
		} else {
			var p RollupPolicy
			if err := json.Unmarshal(definition, &p); err != nil {
				return nil, err
			}
			routeName = string(p.Name)
		}
	}
	vshard := partsformat.Route(partsformat.ID(routeName))
	slot := &c.shards[vshard]
	shard := slot.Load()
	if shard == nil {
		fresh := &policyCatalogShard{schemas: make(map[[32]byte]*sealrollup.Prepared), encodings: make(map[string]*policyDefinition)}
		if slot.CompareAndSwap(nil, fresh) {
			shard = fresh
		} else {
			shard = slot.Load()
		}
	}
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if old := c.lookup(id); old != nil {
		return policyIdentityMatches(old, name, definition)
	}
	// Repeated schemas differ only in their canonical, unescaped metric name.
	// Reuse a previously validated suffix; uncommon/escaped names retain the
	// complete JSON oracle below. This cache has the same fixed bound as schemas.
	if id != 0 && nameEnd > 0 {
		if template := shard.encodings[string(definition[nameEnd:])]; template != nil {
			const start = len(`{"Name":"`)
			if name != "" && name != string(definition[start:nameEnd]) {
				return nil, errors.New("noncanonical rollup policy")
			}
			return c.registerIdentity(id, string(definition[start:nameEnd]), template, vshard, true)
		}
	}
	var p RollupPolicy
	if err := json.Unmarshal(definition, &p); err != nil {
		return nil, err
	}
	canonical, err := EncodeRollupPolicy(p)
	if err != nil {
		return nil, err
	}
	if id == 0 || (name != "" && name != string(p.Name)) || !bytes.Equal(canonical, definition) {
		return nil, errors.New("noncanonical rollup policy")
	}
	digest, err := sealrollup.PolicyDigest(p.Config)
	if err != nil {
		return nil, err
	}
	prepared := shard.schemas[digest]
	if prepared == nil {
		prepared, err = sealrollup.Prepare(p.Config)
		if err != nil {
			return nil, err
		}
	}
	def := newPolicyDefinition(p, canonical, prepared)
	shared, _ := c.definitions.LoadOrStore(string(def.suffix), def)
	def = shared.(*policyDefinition)

	if nameEnd > 0 && len(shard.encodings) < 64 {
		shard.encodings[string(canonical[nameEnd:])] = def
	}
	// Schema reuse is bounded; it does not keep a second all-name directory.
	if len(shard.schemas) < 64 {
		shard.schemas[digest] = def.prepared
	}
	return c.registerIdentity(id, string(p.Name), def, vshard, nameEnd > 0)
}

// idPage returns an epoch-owned page. Directory growth copies pointers only;
// holding pagesMu prevents a concurrent creator from publishing into an old copy.
func (c *PolicyCatalog) idPage(id uint64, create bool) *policyIDPage {
	if id >= denseIDPages {
		p, _ := c.ids.Load(id)
		if p == nil && create {
			p, _ = c.ids.LoadOrStore(id, &policyIDPage{})
		}
		if p != nil {
			return p.(*policyIDPage)
		}
		return nil
	}
	return c.densePage(&c.pages, id, create)
}

// densePage returns page id of directory dir, creating it if create is set.
func (c *PolicyCatalog) densePage(dir *atomic.Pointer[policyIDPages], id uint64, create bool) *policyIDPage {
	d := dir.Load()
	if d != nil && id < uint64(len(d.pages)) {
		if p := d.pages[id].Load(); p != nil {
			return p
		}
	}
	if !create {
		return nil
	}
	c.pagesMu.Lock()
	defer c.pagesMu.Unlock()
	d = dir.Load()
	if d == nil || id >= uint64(len(d.pages)) {
		n := 1
		for uint64(n) <= id {
			n *= 2
		}
		next := &policyIDPages{pages: make([]atomic.Pointer[policyIDPage], n)}
		if d != nil {
			for i := range d.pages {
				next.pages[i].Store(d.pages[i].Load())
			}
		}
		dir.Store(next)
		d = next
	}
	p := d.pages[id].Load()
	if p == nil {
		p = &policyIDPage{}
		d.pages[id].Store(p)
	}
	return p
}

// rowID is the identity's head row ID: its slot when packed, else its ID.
// rowLookup resolves both kinds.
func (h *PolicyIdentity) rowID() uint64 {
	if h.slot != 0 {
		return uint64(h.slot)
	}
	return h.id
}

// durableID maps a head row ID to the ID L0, parts and readers carry.
func durableID(id uint64, lookup func(uint64) *ApplicationPolicy) uint64 {
	if id <= math.MaxUint32 && lookup != nil {
		if h := lookup(id); h != nil && uint64(h.slot) == id {
			return h.id
		}
	}
	return id // a NumericID is its own row ID
}

// durableRow is durableID by page arithmetic: a slot's page holds its base,
// so the translation reads no identity. Head scans (L0, Each) call it per row.
func (c *PolicyCatalog) durableRow(id uint64) uint64 {
	if id <= math.MaxUint32 {
		if p := c.rowPage(id >> 8); p != nil {
			return p.base | id&255
		}
	}
	return id
}

// rowLookup resolves a head row ID (a slot) or a durable ID. A store with
// packed identities holds no NumericID ones (publish), so the two never
// share a value below 2^32.
func (c *PolicyCatalog) rowLookup(id uint64) *PolicyIdentity {
	if id <= math.MaxUint32 {
		if p := c.rowPage(id >> 8); p != nil {
			if h := p.identity(uint32(id)); h != nil {
				return h
			}
		}
	}
	return c.lookup(id)
}

func (c *PolicyCatalog) lookup(id uint64) *PolicyIdentity {
	if IsPackedID(id) {
		if p := c.packedPage(id, false); p != nil {
			return p.identity(uint32(id))
		}
		return nil
	}
	if c.numericSlots != nil {
		c.pagesMu.Lock()
		var h *PolicyIdentity
		if index := c.numericSlots[id]; index != 0 {
			h = c.numericHandles[index-1]
		}
		c.pagesMu.Unlock()
		return h
	}
	if p := c.idPage(id>>10, false); p != nil {
		return p[id&1023].Load()
	}
	return nil
}

// ApplicationPolicy resolves an ID in this engine's immutable catalog epoch.
// The returned identity keeps the catalog alive for its consumers.
func (e *coreEngine) ApplicationPolicy(id uint64) *ApplicationPolicy {
	return e.identities.lookup(id)
}

// MatchesDefinition compares the canonical journal bytes without rebuilding
// ordinary unescaped definitions.
func (h *PolicyIdentity) MatchesDefinition(definition []byte) bool {
	return h.definitionEqual(definition)
}

// Only mutable lifecycle/frontier scalars belong in each owner/part directory.
// Identity, raw policy and schema digest are reconstructed from the shared handle.
type metricMetadata struct {
	BaselineOrder uint64
	ResetOrder    uint64
	LastUpdate    int64
	Revision      uint64
	Frontier      struct {
		Order   uint64
		MaxTime int64
	}
	Version uint8
	Expired bool
}

// beforeReset keeps legacy order masks readable. New lifecycle events use the
// containing part's existing sequence; no point column participates.
func (m *metricMetadata) beforeReset(seq, order uint64) bool {
	if m.Version < 4 {
		return order <= m.ResetOrder
	}
	return m.ResetOrder != 0 && seq <= m.ResetOrder
}

func compactMetadata(m RollupMetadata) metricMetadata {
	var out metricMetadata
	out.BaselineOrder = m.BaselineOrder
	out.ResetOrder = m.ResetOrder
	out.LastUpdate = m.LastUpdate
	out.Revision = m.Revision
	out.Frontier.Order = m.Frontier.Order
	out.Frontier.MaxTime = m.Frontier.MaxTime
	out.Version = m.Version
	out.Expired = m.Expired
	return out
}
func (h *PolicyIdentity) metadata(m metricMetadata) RollupMetadata {
	out := h.metadataScalars(m)
	out.Policy = h.definitionBytes()
	return out
}

// Planning carries immutable identity separately until the part is encoded.
func (h *PolicyIdentity) metadataScalars(m metricMetadata) RollupMetadata {
	return RollupMetadata{BaselineOrder: m.BaselineOrder, ResetOrder: m.ResetOrder, Expired: m.Expired, Version: m.Version, ID: h.id, Frontier: sealrollup.Frontier{Order: m.Frontier.Order, MaxTime: m.Frontier.MaxTime, Policy: h.policy.prepared.Digest()}, LastUpdate: m.LastUpdate, Revision: m.Revision}
}
func (m *readMetricState) metadata() RollupMetadata { return m.PolicyIdentity.metadata(m.meta) }

// Directory keys were validated when their immutable identity was installed.
func (m *readMetricState) metadataForName(name string) (RollupPolicy, RollupMetadata) {
	h := m.PolicyIdentity
	out := h.metadataScalars(m.meta)
	out.Policy = h.appendDefinitionName(make([]byte, 0, len(name)+len(h.policy.suffix)+16), name)
	return RollupPolicy{Name: partsformat.ID(name), Group: h.policy.Group, Config: h.schema()}, out
}

// metadataOf returns the committed metadata of m, installed under id.
func (r *coreRollups) metadataOf(id uint64, m *PolicyIdentity) RollupMetadata {
	return m.metadata(r.meta[r.slotOf(id, m)])
}

type policyName struct {
	*policyDefinition
}

func (h *PolicyIdentity) schema() sealrollup.Config { return h.policy.prepared.Config() }
func (h *PolicyIdentity) rollupPolicy() RollupPolicy {
	return RollupPolicy{Name: h.metricName(), Group: h.policy.Group, Config: h.schema()}
}

// Only plain ASCII names take the suffix fast path. JSON escaping, UTF-8
// replacement, HTML escaping and unusual input all go through encoding/json.
func canonicalNameEnd(definition []byte) int {
	const prefix = `{"Name":"`
	if !bytes.HasPrefix(definition, []byte(prefix)) {
		return 0
	}
	for i := len(prefix); i < len(definition); i++ {
		c := definition[i]
		if c == '"' {
			if i == len(prefix) || i-len(prefix) > partsformat.MaxNameBytes {
				return 0
			}
			return i
		}
		if c < 0x20 || c >= 0x7f || c == '\\' || c == '<' || c == '>' || c == '&' {
			return 0
		}
	}
	return 0
}

// Idle closure changes no input activity revision or source order. Its committed
// watermark breaks otherwise equal metadata ties, including after merge/reopen.
func (m metricMetadata) after(other metricMetadata) bool {
	return m.Frontier.Order > other.Frontier.Order || m.Frontier.Order == other.Frontier.Order && (m.Revision > other.Revision)
}
