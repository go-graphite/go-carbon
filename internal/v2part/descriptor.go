package v2part

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"
	"unicode/utf8"
)

type Digest = [32]byte

// ArchivePolicy carries the exact immutable schema/aggregation/encoding bytes.
// Multiple policies for the same archive are allowed in one part. Definitions
// use the producer's versioned Encoding, never a host-local catalogue ordinal.
type ArchivePolicy struct {
	Archive    uint32
	Digest     Digest
	Definition []byte
}

// Provenance identifies the original source incarnation and serial ordering
// stream, not the current location. Orders are inclusive producer assertions.
type Provenance struct {
	Incarnation PartID
	Stream      string
	MinOrder    uint64
	MaxOrder    uint64
	// Seq is the owner's seal number (its frontier NextPart) at publish; a
	// merged part takes its inputs' maximum. Merges take only Seq-adjacent
	// parts. Older producers omit it (zero): such parts sort before every
	// numbered part, among themselves by MinOrder, which was their order.
	Seq uint64 `json:",omitempty"`
}

type Coverage struct {
	// MinClock is the oldest admission clock in seconds; zero means unknown.
	MinClock int64 `json:",omitempty"`
	MinTime  int64
	MaxTime  int64 // inclusive event time, NOT GCP3's physical BlockStart
	Names    uint64
	Records  uint64
	Policies []ArchivePolicy
	// Expiry bounds in event seconds, computed by the producer from each
	// record's retention. MinExpiry covers data records only (zero: none or
	// unknown); MaxExpiry also covers metric envelopes (zero: unknown, never
	// retired by age). Older producers omit both.
	MinExpiry int64 `json:",omitempty"`
	MaxExpiry int64 `json:",omitempty"`
}

// Spec is supplied before a sorted stream is written. Coverage times and policy
// definitions must be derived from authoritative stored records by the producer;
// the generic SST layer treats values as opaque and never reinterprets history.
type Spec struct {
	Scope    Scope
	Encoding string
	Source   Provenance
	MinTime  int64
	MaxTime  int64
	Policies []ArchivePolicy
	MinClock int64 // See Coverage.MinClock.
	// See Coverage.MinExpiry/MaxExpiry.
	MinExpiry int64
	MaxExpiry int64
}

type Descriptor struct {
	Version    uint32
	KeyVersion uint32
	Scope      Scope
	Encoding   string
	Source     Provenance
	Bytes      uint64
	SHA256     Digest
	FirstKey   []byte
	LastKey    []byte
	Coverage   Coverage
	// VShards is the sorted, exact routed inventory recorded by the seal
	// writer. Omitted by older producers; readers retain their scan fallback.
	VShards []uint16 `json:",omitempty"`
	// DictGeneration is the name dictionary generation an ID-keyed part (schema
	// IDFileVersion) needs; zero for name-keyed parts.
	DictGeneration uint64 `json:",omitempty"`
	// NameIndex locates discovery data in the move descriptor companion.
	// Older indexed seals carry an uncompressed range in the SST instead.
	NameIndex NameIndexRange `json:",omitzero"`
}

type NameIndexRange struct {
	Offset uint64
	Bytes  uint64
	File   Digest `json:",omitzero"`
}

func validateSpec(s Spec) error {
	if s.Scope.Group == "" || s.Scope.Part == (PartID{}) || s.Source.Incarnation == (PartID{}) || s.Source.Stream == "" || s.Encoding == "" {
		return errors.New("part identity, encoding and source required")
	}
	if !utf8.ValidString(string(s.Scope.Group)) || !utf8.ValidString(s.Encoding) || !utf8.ValidString(s.Source.Stream) {
		return errors.New("invalid UTF-8 descriptor identity")
	}
	vshard := s.Scope.VShard
	if vshard == GroupVShard {
		if s.Encoding != DenseEncoding {
			return errors.New("group files require dense encoding")
		}
		vshard = 0
	}
	if _, err := PartitionPrefixForGroup(s.Scope.Group, vshard, s.Scope.Partition); err != nil {
		return err
	}
	if s.MinClock < 0 {
		return errors.New("invalid part admission clock")
	}
	if s.MinTime > s.MaxTime || s.Source.MinOrder > s.Source.MaxOrder {
		return errors.New("inverted part coverage")
	}
	if s.MinExpiry < 0 || s.MaxExpiry < 0 || (s.MinExpiry != 0 && (s.MaxExpiry == 0 || s.MinExpiry > s.MaxExpiry)) {
		return errors.New("invalid part expiry bounds")
	}
	for _, p := range s.Policies {
		if p.Archive == MetadataArchive || len(p.Definition) == 0 || sha256.Sum256(p.Definition) != p.Digest {
			return errors.New("invalid archive policy")
		}
	}
	if _, err := canonicalPolicies(s.Policies); err != nil {
		return err
	}
	return nil
}

func (d Descriptor) Validate() error {
	if err := d.validate(); err != nil {
		return err
	}
	RegisterPolicies(d.Coverage.Policies)
	return nil
}

func (d Descriptor) validate() error {
	wantVersion, wantKey := uint32(SchemaVersion), uint32(KeyVersion)
	if d.Encoding == DenseEncoding {
		wantVersion = GroupFileVersion
	}
	byID := d.DictGeneration != 0
	if byID {
		if d.Encoding != DenseEncoding || !IDKeys.Load() {
			return errors.New("ID-keyed parts are switched off or not dense")
		}
		wantVersion, wantKey = IDFileVersion, IDKeyVersion
	}
	if d.Version != wantVersion || d.KeyVersion != wantKey {
		return errors.New("unsupported part schema/key version")
	}
	if err := validateSpec(d.Spec()); err != nil {
		return err
	}
	if d.Bytes == 0 || d.SHA256 == (Digest{}) || d.Coverage.Names == 0 || d.Coverage.Records < d.Coverage.Names {
		return errors.New("empty part descriptor")
	}
	if index := d.NameIndex; index != (NameIndexRange{}) {
		if byID || d.Encoding != DenseEncoding || index.Offset == 0 || index.Bytes == 0 {
			return errors.New("invalid part name index range")
		}
		if index.File != (Digest{}) {
			if index.Offset >= MaxDescriptorBytes || index.Bytes > MaxDescriptorBytes-index.Offset {
				return errors.New("invalid move name index range")
			}
		} else if index.Offset >= d.Bytes || index.Bytes < d.Coverage.Names || index.Bytes >= d.Bytes-index.Offset {
			return errors.New("invalid seal name index range")
		}
	}
	first, err := DecodeKey(d.FirstKey)
	if err != nil {
		return err
	}
	last, err := DecodeKey(d.LastKey)
	if err != nil {
		return err
	}
	if first.ByID != byID || last.ByID != byID {
		return errors.New("part key generation does not match its schema")
	}
	if !d.Scope.contains(first) || !d.Scope.contains(last) || bytes.Compare(d.FirstKey, d.LastKey) > 0 {
		return errors.New("part key range outside scope")
	}
	if len(d.VShards) > 0 {
		if len(d.VShards) > VirtualShards || d.VShards[0] != first.VShard || d.VShards[len(d.VShards)-1] != last.VShard {
			return errors.New("part vshard inventory outside key range")
		}
		for i, v := range d.VShards {
			if v >= VirtualShards || (i > 0 && d.VShards[i-1] >= v) {
				return errors.New("unordered part vshard inventory")
			}
		}
	}
	return nil
}

// Spec returns the input coverage and identity for rewriting this part.
func (d Descriptor) Spec() Spec {
	return Spec{Scope: d.Scope, Encoding: d.Encoding, Source: d.Source, MinClock: d.Coverage.MinClock, MinTime: d.Coverage.MinTime, MaxTime: d.Coverage.MaxTime, Policies: d.Coverage.Policies, MinExpiry: d.Coverage.MinExpiry, MaxExpiry: d.Coverage.MaxExpiry}
}

// Descriptor starts the descriptor for a part before its records are written.
// The writer owns validation, physical keys, counts and byte checksums.
func (s Spec) Descriptor() Descriptor {
	return Descriptor{Scope: s.Scope, Encoding: s.Encoding, Source: s.Source, Coverage: Coverage{
		MinClock: s.MinClock, MinTime: s.MinTime, MaxTime: s.MaxTime,
		Policies: s.Policies, MinExpiry: s.MinExpiry, MaxExpiry: s.MaxExpiry,
	}}
}

func canonicalPolicies(in []ArchivePolicy) ([]ArchivePolicy, error) {
	out := slices.Clone(in)
	slices.SortFunc(out, func(a, b ArchivePolicy) int {
		if a.Archive < b.Archive {
			return -1
		}
		if a.Archive > b.Archive {
			return 1
		}
		return bytes.Compare(a.Digest[:], b.Digest[:])
	})
	for i := range out {
		out[i].Definition = bytes.Clone(out[i].Definition)
		if i > 0 && out[i].Archive == out[i-1].Archive && out[i].Digest == out[i-1].Digest {
			return nil, errors.New("duplicate archive policy")
		}
	}
	return out, nil
}

// MarshalBinary is canonical JSON of a versioned fixed-field struct. Byte arrays
// are JSON integer arrays and byte slices are base64, as in encoding/json.
// No maps, floating point, whitespace or unknown fields enter the digest.
func (d Descriptor) MarshalBinary() ([]byte, error) {
	b, err := d.marshalBinary()
	if err == nil {
		RegisterPolicies(d.Coverage.Policies)
	}
	return b, err
}

func (d Descriptor) marshalBinary() ([]byte, error) {
	if err := d.validate(); err != nil {
		return nil, err
	}
	policies, err := canonicalPolicies(d.Coverage.Policies)
	if err != nil {
		return nil, err
	}
	d.Coverage.Policies = policies
	b, err := json.Marshal(d)
	if len(b) > MaxDescriptorBytes {
		return nil, errors.New("descriptor too large")
	}
	return b, err
}
func (d Descriptor) Digest() (Digest, error) {
	b, err := d.MarshalBinary()
	if err != nil {
		return Digest{}, err
	}
	return sha256.Sum256(append([]byte("go-carbon-v2part-descriptor-v1\x00"), b...)), nil
}

const MaxDescriptorBytes = 16 << 20

const moveDescriptorMagic = "GCV2MOVE1\n"

// MoveDescriptor packages a canonical descriptor and its opaque discovery
// index in the same transfer object. The SST and its identity are untouched.
// Keeping the JSON first lets the receipt journal recognize the descriptor.
// If the index would exceed the descriptor limit, the original descriptor
// remains usable with streaming discovery.
func MoveDescriptor(descriptor, index []byte) []byte {
	if len(index) == 0 || len(moveDescriptorMagic)+len(descriptor)+1+len(index) > MaxDescriptorBytes {
		return descriptor
	}
	out := make([]byte, 0, len(moveDescriptorMagic)+len(descriptor)+1+len(index))
	out = append(out, descriptor...)
	out = append(out, '\n')
	out = append(out, moveDescriptorMagic...)
	return append(out, index...)
}

// ParseDescriptor accepts only the canonical representation, rejecting unknown
// versions, extra/trailing fields, duplicate fields and noncanonical encodings.
func ParseDescriptor(b []byte) (Descriptor, error) {
	return parseDescriptor(b, nil)
}

// ParseDescriptorWithDigest reuses the whole-file checksum of an already
// verified descriptor. The caller must pass the digest of exactly b.
func ParseDescriptorWithDigest(b []byte, digest Digest) (Descriptor, error) {
	return parseDescriptor(b, &digest)
}

func parseDescriptor(b []byte, digest *Digest) (Descriptor, error) {
	d, err := inspectDescriptor(b, digest)
	if err == nil {
		RegisterPolicies(d.Coverage.Policies)
	}
	return d, err
}

// InspectDescriptor validates a descriptor without adding its policies to the
// process-wide registry. Use it for offline metadata inspection.
func InspectDescriptor(b []byte) (Descriptor, error) {
	return inspectDescriptor(b, nil)
}

func inspectDescriptor(b []byte, digest *Digest) (Descriptor, error) {
	if len(b) > MaxDescriptorBytes {
		return Descriptor{}, errors.New("descriptor too large")
	}
	magic := []byte(moveDescriptorMagic)
	descriptor, tail, _ := bytes.Cut(b, []byte{'\n'})
	index, indexed := bytes.CutPrefix(tail, magic)
	if legacy, ok := bytes.CutPrefix(b, magic); ok {
		descriptor, index, _ = bytes.Cut(legacy, []byte{'\n'})
		indexed = true
	}
	if !indexed {
		return inspectCanonicalDescriptor(b)
	}
	if len(index) == 0 {
		return Descriptor{}, errors.New("invalid move descriptor companion")
	}
	d, err := inspectCanonicalDescriptor(descriptor)
	if err != nil {
		return Descriptor{}, err
	}
	if d.NameIndex != (NameIndexRange{}) {
		return Descriptor{}, errors.New("move descriptor already has a name index")
	}
	var sum Digest
	if digest == nil {
		sum = sha256.Sum256(b)
	} else {
		sum = *digest
	}
	d.NameIndex = NameIndexRange{Offset: uint64(len(b) - len(index)), Bytes: uint64(len(index)), File: sum}
	return d, d.validate()
}

func inspectCanonicalDescriptor(b []byte) (Descriptor, error) {
	var d Descriptor
	if err := json.Unmarshal(b, &d); err != nil {
		return d, err
	}
	canonical, err := d.marshalBinary()
	if err != nil {
		return Descriptor{}, err
	}
	if !bytes.Equal(b, canonical) {
		return Descriptor{}, errors.New("noncanonical part descriptor")
	}
	return d, nil
}
