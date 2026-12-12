// Package namefp provides a process-local fingerprint for name lookups.
// Its seed changes across processes. Callers must compare the original bytes
// before treating a match as an identity.
package namefp

import (
	"hash/maphash"

	"github.com/zeebo/xxh3"
)

var seed = maphash.MakeSeed()

type Fingerprint struct {
	Hash  uint64
	Route uint32
}

// Of combines a seeded hash with the high bits of a stable name hash.
func Of(name []byte) Fingerprint {
	return Fingerprint{Hash: maphash.Bytes(seed, name), Route: uint32(xxh3.Hash(name) >> 32)}
}
