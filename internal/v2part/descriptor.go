package v2part

// Digest identifies the exact bytes of an immutable object.
type Digest = [32]byte

// PartID identifies an immutable part or source incarnation.
type PartID [16]byte

// Provenance identifies the original source incarnation and serial ordering
// stream. Orders are inclusive producer assertions.
type Provenance struct {
	Incarnation PartID
	Stream      string
	MinOrder    uint64
	MaxOrder    uint64
	Seq         uint64 `json:",omitempty"`
}
