package v2part

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"unicode/utf8"
)

// Digest identifies the exact bytes of an immutable object.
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
	// merged part takes its inputs' maximum. Older producers omit it.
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
	// DictionarySHA256 binds GCI2 keys to the exact admitted catalog.
	DictionarySHA256 string `json:",omitempty"`
}

func (d Descriptor) validateMetadata() error {
	if d.Scope.Group == "" || d.Scope.Part == (PartID{}) || d.Source.Incarnation == (PartID{}) || d.Source.Stream == "" || d.Encoding == "" {
		return errors.New("part identity, encoding and source required")
	}
	if !utf8.ValidString(string(d.Scope.Group)) || !utf8.ValidString(d.Encoding) || !utf8.ValidString(d.Source.Stream) {
		return errors.New("invalid UTF-8 descriptor identity")
	}
	vshard := d.Scope.VShard
	if vshard == GroupVShard {
		if d.Encoding != DenseEncoding {
			return errors.New("group files require dense encoding")
		}
		vshard = 0
	}
	if vshard >= VirtualShards || len(d.Scope.Group) > MaxNameBytes {
		return errors.New("invalid part scope")
	}
	if d.Coverage.MinClock < 0 {
		return errors.New("invalid part admission clock")
	}
	if d.Coverage.MinTime > d.Coverage.MaxTime || d.Source.MinOrder > d.Source.MaxOrder {
		return errors.New("inverted part coverage")
	}
	if d.Coverage.MinExpiry < 0 || d.Coverage.MaxExpiry < 0 || (d.Coverage.MinExpiry != 0 && (d.Coverage.MaxExpiry == 0 || d.Coverage.MinExpiry > d.Coverage.MaxExpiry)) {
		return errors.New("invalid part expiry bounds")
	}
	for _, p := range d.Coverage.Policies {
		if p.Archive == MetadataArchive || len(p.Definition) == 0 || sha256.Sum256(p.Definition) != p.Digest {
			return errors.New("invalid archive policy")
		}
	}
	if _, err := canonicalPolicies(d.Coverage.Policies); err != nil {
		return err
	}
	return nil
}

func (d Descriptor) validKeyFormat() bool {
	if d.DictionarySHA256 != "" {
		digest, err := hex.DecodeString(d.DictionarySHA256)
		return err == nil && len(digest) == sha256.Size && hex.EncodeToString(digest) == d.DictionarySHA256 &&
			d.Version == IDFileVersion && d.KeyVersion == IDKeyVersion
	}
	version := uint32(SchemaVersion)
	if d.Encoding == DenseEncoding {
		version = GroupFileVersion
	}
	return d.Version == version && d.KeyVersion == KeyVersion
}

func (d Descriptor) contains(k Key) bool {
	return d.Scope.contains(k) && k.ByID == (d.DictionarySHA256 != "")
}

func (d Descriptor) Validate() error {
	if !d.validKeyFormat() {
		return errors.New("unsupported part schema/key version")
	}
	if err := d.validateMetadata(); err != nil {
		return err
	}
	if d.Bytes == 0 || d.SHA256 == (Digest{}) || d.Coverage.Names == 0 || d.Coverage.Records < d.Coverage.Names {
		return errors.New("empty part descriptor")
	}
	first, err := Decode(d.FirstKey)
	if err != nil {
		return err
	}
	last, err := Decode(d.LastKey)
	if err != nil {
		return err
	}
	if !d.contains(first) || !d.contains(last) || bytes.Compare(d.FirstKey, d.LastKey) > 0 {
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
	if err := d.Validate(); err != nil {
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

// ParseDescriptor accepts only the canonical representation, rejecting unknown
// versions, extra/trailing fields, duplicate fields and noncanonical encodings.
func ParseDescriptor(b []byte) (Descriptor, error) {
	var d Descriptor
	if len(b) > MaxDescriptorBytes {
		return d, errors.New("descriptor too large")
	}
	if err := json.Unmarshal(b, &d); err != nil {
		return d, err
	}
	canonical, err := d.MarshalBinary()
	if err != nil {
		return Descriptor{}, err
	}
	if !bytes.Equal(b, canonical) {
		return Descriptor{}, errors.New("noncanonical part descriptor")
	}
	return d, nil
}
