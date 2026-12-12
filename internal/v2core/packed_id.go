package v2core

// Packed IDs reserve bit 63 and encode a group index, virtual shard and
// dictionary-local ID. An offline packed owner has one group at index 1.
const (
	packedIDBit = uint64(1) << 63
	packedGroup = uint16(1)
)

// packID assembles a packed ID. The group index must fit 15 bits.
func packID(group, shard uint16, id uint32) uint64 {
	return packedIDBit | uint64(group)<<48 | uint64(shard)<<32 | uint64(id)
}

// IsPackedID distinguishes dictionary IDs from the original native numeric IDs.
func IsPackedID(id uint64) bool { return id&packedIDBit != 0 }

// UnpackID splits an ID produced by packID.
func UnpackID(id uint64) (group, shard uint16, local uint32) {
	return uint16((id &^ packedIDBit) >> 48), uint16(id >> 32), uint32(id)
}
