//go:build !linux || !cgo

package v2part

import (
	"errors"

	"github.com/cockroachdb/pebble/sstable"
)

const mmapDense = false

func openMappedPart(partFile, uint64) (sstable.ReadableFile, error) {
	return nil, errors.New("mapped dense reads require Linux with cgo")
}
