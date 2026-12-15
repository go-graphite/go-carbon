// Package rulergen defines the private remote-write identity shared by the
// ruler publisher and writable Prometheus owner.
package rulergen

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// Header is sent only to a writer configured for ruler generations.
const Header = "X-Prometheus-Ruler-Generation"

var (
	ErrStamp   = errors.New("missing or invalid ruler generation stamp")
	ErrStale   = errors.New("ruler generation is stale")
	ErrExpired = errors.New("ruler generation has expired")
	ErrChanged = errors.New("ruler batch differs from the acknowledged batch")
	ErrTick    = errors.New("ruler tick precedes the latest admitted tick")
)

// Group is the SHA-256 of the canonical rule storage key. Tick is the
// scheduled evaluation time in Unix nanoseconds, before the query offset.
// Batch is the ordinal within the tick (zero is reserved for activation).
// Expires is the ownership deadline in Unix nanoseconds.
type Stamp struct {
	Group         [sha256.Size]byte
	Epoch, Batch  uint64
	Tick, Expires int64
}

func (s Stamp) String() string {
	return fmt.Sprintf("%x.%d.%d.%d.%d", s.Group, s.Epoch, s.Tick, s.Batch, s.Expires)
}

func (s Stamp) Valid() bool {
	return s.Group != ([sha256.Size]byte{}) && s.Epoch != 0 && s.Tick > 0 && s.Expires > 0
}

func Parse(value string) (Stamp, error) {
	var s Stamp
	if len(value) > sha256.Size*2+4+4*20 {
		return s, ErrStamp
	}
	fields := strings.Split(value, ".")
	if len(fields) != 5 || len(fields[0]) != hex.EncodedLen(len(s.Group)) {
		return s, ErrStamp
	}
	_, groupErr := hex.Decode(s.Group[:], []byte(fields[0]))
	epoch, epochErr := strconv.ParseUint(fields[1], 10, 64)
	tick, tickErr := strconv.ParseInt(fields[2], 10, 64)
	batch, batchErr := strconv.ParseUint(fields[3], 10, 64)
	expires, expiresErr := strconv.ParseInt(fields[4], 10, 64)
	s.Epoch, s.Tick, s.Batch, s.Expires = epoch, tick, batch, expires
	if groupErr != nil || epochErr != nil || tickErr != nil || batchErr != nil || expiresErr != nil ||
		!s.Valid() || s.String() != value {
		return Stamp{}, ErrStamp
	}
	return s, nil
}
