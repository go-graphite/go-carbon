// Package v2part defines the identity and descriptor of portable immutable parts.
package v2part

import (
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
)

// Keep existing names and part IDs byte-for-byte across the two packages.
type ID = partsformat.ID
type Group = partsformat.Group
type PartID = partsformat.PartID
type Key = partsformat.Key

const (
	VirtualShards    = partsformat.VirtualShards
	MaxNameBytes     = partsformat.MaxNameBytes
	KeyVersion       = 3
	SchemaVersion    = 1
	GroupFileVersion = 2
	IDFileVersion    = 3
	IDKeyVersion     = 2
	// GroupVShard marks a descriptor whose SST can span shards within a group.
	GroupVShard     uint16 = 65535
	MetadataArchive        = ^uint32(0)
	DenseEncoding          = "core-rollup-dense-v1"
)

func Decode(b []byte) (Key, error) { return partsformat.DecodeKey(b) }

// Scope identifies one immutable file independently of its current owner.
// A producer may reuse a part ID across distinct scopes.
type Scope struct {
	Group     Group
	VShard    uint16
	Partition int64
	Part      PartID
}

func (s Scope) contains(k Key) bool {
	return k.Group == s.Group && (k.VShard == s.VShard || s.VShard == GroupVShard) && k.Partition == s.Partition && k.Part == s.Part
}

// MonthPartition gives the committed UTC partition of a native archive sample.
func MonthPartition(timestamp int64) int64 {
	y, m, _ := time.Unix(timestamp, 0).UTC().Date()
	return time.Date(y, m, 1, 0, 0, 0, 0, time.UTC).Unix()
}
