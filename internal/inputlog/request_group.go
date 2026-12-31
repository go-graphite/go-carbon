package inputlog

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"slices"

	"google.golang.org/protobuf/encoding/protowire"
)

const requestGroupMagic = "GCPW\x02"

// MaxRequestGroup fits the seven bits reserved for the request count in a
// Prometheus checkpoint group descriptor.
const MaxRequestGroup = 127

// RequestGroupHeaderBytes is the fixed framing overhead per journal segment.
const RequestGroupHeaderBytes = requestHeader

// RequestGroupWriter reuses the frame buffer across ordered journal commits.
type RequestGroupWriter struct {
	frame []byte
}

// Write publishes one indivisible group. The caller serializes writes and
// supplies a fresh path for the first sequence.
func (w *RequestGroupWriter) Write(path string, first uint64, requests [][]byte) error {
	return w.WriteBefore(path, first, requests, nil)
}

// WriteBefore invokes before on the complete borrowed frame before making the
// segment visible locally. The callback must finish reading it before returning.
func (w *RequestGroupWriter) WriteBefore(path string, first uint64, requests [][]byte, before func([]byte) error) error {
	if len(requests) == 0 || len(requests) > MaxRequestGroup || first == 0 ||
		uint64(len(requests)-1) > math.MaxUint64-first {
		return errors.New("invalid request group size")
	}
	size := requestHeader
	for _, record := range requests {
		if len(record) == 0 {
			return errors.New("empty request record")
		}
		size += protowire.SizeBytes(len(record))
	}
	frame := slices.Grow(w.frame[:0], size)[:requestHeader]
	for _, record := range requests {
		frame = protowire.AppendBytes(frame, record)
	}
	const maxRetained = 4 << 20
	if cap(frame) <= maxRetained {
		w.frame = frame[:0]
	}
	putRequestHeader(frame[:requestHeader], requestGroupMagic, first, frame[requestHeader:])
	if before != nil {
		if err := before(frame); err != nil {
			return err
		}
	}
	return publishRequestSegment(path, frame)
}

func putRequestHeader(header []byte, magic string, sequence uint64, payload []byte) {
	copy(header, magic)
	binary.LittleEndian.PutUint64(header[len(magic):], sequence)
	crc := crc32.Update(crc32.ChecksumIEEE(header[:requestHeader-4]), crc32.IEEETable, payload)
	binary.LittleEndian.PutUint32(header[requestHeader-4:], crc)
}

func publishRequestSegment(path string, buffers ...[]byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	for _, buffer := range buffers {
		if _, err = f.Write(buffer); err != nil {
			break
		}
	}
	if err == nil {
		err = datasync(f)
	}
	if err = errors.Join(err, f.Close()); err == nil {
		err = os.Rename(tmp, path)
	}
	if err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return syncDir(filepath.Dir(path))
}

// RestoreRequestSegment installs an already validated original frame while the
// caller holds the journal's root lock.
func RestoreRequestSegment(path string, frame []byte) error {
	return publishRequestSegment(path, frame)
}

// ReadRequestSegment verifies a committed group and returns its ordered records.
func ReadRequestSegment(path string, sequence uint64) (records [][]byte, err error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ParseRequestSegment(b, sequence)
}

// ParseRequestSegment verifies the frame and returns records borrowing b.
func ParseRequestSegment(b []byte, sequence uint64) (records [][]byte, err error) {
	if len(b) < requestHeader ||
		binary.LittleEndian.Uint64(b[len(requestGroupMagic):]) != sequence {
		return nil, errors.New("invalid request segment header")
	}
	magic := string(b[:len(requestGroupMagic)])
	if magic != requestGroupMagic {
		return nil, errors.New("invalid request segment version")
	}
	payload := b[requestHeader:]
	crc := crc32.Update(crc32.ChecksumIEEE(b[:requestHeader-4]), crc32.IEEETable, payload)
	if crc != binary.LittleEndian.Uint32(b[requestHeader-4:]) {
		return nil, errors.New("request segment checksum mismatch")
	}
	for len(payload) > 0 {
		record, n := protowire.ConsumeBytes(payload)
		if n < 0 || len(record) == 0 || len(records) == MaxRequestGroup {
			return nil, errors.New("invalid request group framing")
		}
		records = append(records, record)
		payload = payload[n:]
	}
	if len(records) == 0 || sequence == 0 || uint64(len(records)-1) > math.MaxUint64-sequence {
		return nil, errors.New("invalid request group sequence")
	}
	return records, nil
}
