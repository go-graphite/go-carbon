package v2part

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"os"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
)

// ReadMode selects how the SST reader accesses immutable data.
type ReadMode uint8

const (
	ReadAuto     ReadMode = iota // map when supported, otherwise use positional reads
	ReadPortable                 // always use positional reads
	ReadMmap                     // require a mapping
)

// ScanDense verifies a dense SST and expands each occupied slot into its
// original part key and singleton value. Metadata bytes are preserved. The
// header counts physical SST rows, and callback slices are borrowed only
// until the callback returns. The file must remain immutable through the scan.
func ScanDense(ctx context.Context, root *os.Root, name string, expected Descriptor, mode ReadMode, visit func(Row) error) (Header, error) {
	if expected.Encoding != DenseEncoding || visit == nil || mode > ReadMmap {
		return Header{}, errors.New("scan requires a dense part, valid read mode and row visitor")
	}
	return inspect(ctx, root, name, &expected, mode, denseVisitor(ctx, func(row ArchiveRow) error { return visit(row.Row) }))
}

func denseVisitor(ctx context.Context, visit func(ArchiveRow) error) func(Key, Row) error {
	return denseVisitorWithScratch(ctx, visit, new([]denseRecord))
}

func denseVisitorWithScratch(ctx context.Context, visit func(ArchiveRow) error, scratch *[]denseRecord) func(Key, Row) error {
	var key, last []byte
	var value [26]byte
	emit := func(k, v []byte, replayed bool) error {
		if bytes.Compare(last, k) >= 0 {
			return errors.New("overlapping or unordered dense rows")
		}
		last = append(last[:0], k...)
		return visit(ArchiveRow{Row: Row{Key: k, Value: v}, Replayed: replayed})
	}
	return func(k Key, row Row) error {
		if k.Ordinal != 0 || (k.Archive == MetadataArchive && k.BlockStart != 0) {
			return errors.New("noncanonical dense key")
		}
		if k.Archive == MetadataArchive {
			return emit(row.Key, row.Value, false)
		}
		envelope, run, err := splitDenseHeader(row.Value)
		if err != nil {
			return err
		}
		records, err := decodeDenseRun(*scratch, k.Archive, k.BlockStart, run)
		if err != nil {
			return err
		}
		*scratch = records
		key = append(key[:0], row.Key...)
		setSlot := func(slot int64) {
			binary.BigEndian.PutUint64(key[len(key)-12:], uint64(slot)^(1<<63))
		}
		if k.ByID {
			setSlot = func(slot int64) {
				binary.BigEndian.PutUint32(key[len(key)-4:], uint32(slot))
			}
		}
		for _, record := range liveDenseSlots(records) {
			if err := ctx.Err(); err != nil {
				return err
			}
			if k.ByID && (record.Slot < 0 || record.Slot > int64(^uint32(0))) {
				return errors.New("dense slot does not fit an ID-keyed part")
			}
			setSlot(record.Slot)
			sealrollup.PutRecord(&value, sealrollup.Sample{Time: record.Time, Bits: record.Bits}, record.Order, record.Correction)
			if err := emit(key, value[:], record.Replayed); err != nil {
				return err
			}
		}
		if envelope != nil {
			if k.ByID {
				key[len(key)-partsformat.IDKeyTail] = partsformat.IDArchiveLimit
			} else {
				binary.BigEndian.PutUint32(key[len(key)-16:], MetadataArchive)
			}
			setSlot(0)
			return emit(key, envelope, false)
		}
		return nil
	}
}
