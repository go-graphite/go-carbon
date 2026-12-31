package inputlog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"

	"github.com/go-graphite/go-carbon/internal/filesync"
)

const (
	requestMagic    = "GCPW\x01"
	checkpointMagic = "GCIC\x01"
	requestHeader   = len(requestMagic) + 8 + 4
	maxRequestBytes = 8 << 20
	requestName     = "intake.request"
	checkpointName  = "intake.checkpoint"
)

// RequestLog is the native owner's single in-flight request journal. It does
// not share files with the classic arrival log. The caller owns root and must
// hold its exclusive writer lock and serialize all operations.
type RequestLog struct {
	root *os.Root
}

type RequestRecord struct {
	Sequence uint64
	Payload  []byte
}

// OpenRequestLog discards unpublished stages and returns the committed
// checkpoint and any request still ahead of it. Committed frames fail closed
// on corruption, including an obsolete request awaiting retirement.
func OpenRequestLog(root *os.Root) (*RequestLog, RequestRecord, RequestRecord, error) {
	l := &RequestLog{root: root}
	for _, name := range []string{requestName, checkpointName} {
		if err := root.Remove(name + ".tmp"); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, RequestRecord{}, RequestRecord{}, err
		}
	}
	checkpoint, err := l.read(checkpointName, checkpointMagic)
	if err != nil {
		return nil, checkpoint, RequestRecord{}, err
	}
	pending, err := l.read(requestName, requestMagic)
	if err != nil {
		return nil, checkpoint, pending, err
	}
	switch {
	case pending.Sequence == 0:
	case pending.Sequence == checkpoint.Sequence:
		err = l.Retire()
		pending = RequestRecord{}
	case pending.Sequence-1 != checkpoint.Sequence:
		err = errors.New("native request does not follow its checkpoint")
	}
	return l, checkpoint, pending, err
}

// Stage makes an application recoverable before the owner can apply it.
func (l *RequestLog) Stage(record RequestRecord) error {
	return l.publish(requestName, requestMagic, record)
}

// Checkpoint durably advances the applied sequence before request retirement.
func (l *RequestLog) Checkpoint(record RequestRecord) error {
	return l.publish(checkpointName, checkpointMagic, record)
}

// Retire removes a request covered by a durable checkpoint.
func (l *RequestLog) Retire() error {
	if err := l.root.Remove(requestName); err != nil {
		return err
	}
	return l.sync()
}

func requestChecksum(header, payload []byte) uint32 {
	return crc32.Update(crc32.ChecksumIEEE(header[:requestHeader-4]), crc32.IEEETable, payload)
}

func (l *RequestLog) publish(name, magic string, record RequestRecord) error {
	if record.Sequence == 0 || len(record.Payload) == 0 || len(record.Payload) > maxRequestBytes {
		return errors.New("invalid native request record")
	}
	var header [requestHeader]byte
	copy(header[:], magic)
	binary.LittleEndian.PutUint64(header[len(magic):], record.Sequence)
	binary.LittleEndian.PutUint32(header[requestHeader-4:], requestChecksum(header[:], record.Payload))
	tmp := name + ".tmp"
	f, err := l.root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err = f.Write(header[:]); err == nil {
		_, err = f.Write(record.Payload)
	}
	if err == nil {
		err = datasync(f)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := l.root.Rename(tmp, name); err != nil {
		return err
	}
	return l.sync()
}

func (l *RequestLog) read(name, magic string) (_ RequestRecord, err error) {
	f, err := l.root.Open(name)
	if errors.Is(err, os.ErrNotExist) {
		return RequestRecord{}, nil
	}
	if err != nil {
		return RequestRecord{}, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	st, err := f.Stat()
	if err != nil {
		return RequestRecord{}, err
	}
	if !st.Mode().IsRegular() {
		return RequestRecord{}, fmt.Errorf("invalid native request file %s", name)
	}
	raw, err := io.ReadAll(io.LimitReader(f, int64(requestHeader+maxRequestBytes+1)))
	if err != nil {
		return RequestRecord{}, err
	}
	if len(raw) <= requestHeader || len(raw) > requestHeader+maxRequestBytes ||
		string(raw[:len(magic)]) != magic ||
		requestChecksum(raw[:requestHeader], raw[requestHeader:]) != binary.LittleEndian.Uint32(raw[requestHeader-4:]) {
		return RequestRecord{}, fmt.Errorf("invalid native request frame %s", name)
	}
	sequence := binary.LittleEndian.Uint64(raw[len(magic):])
	if sequence == 0 {
		return RequestRecord{}, fmt.Errorf("invalid native request sequence in %s", name)
	}
	return RequestRecord{sequence, raw[requestHeader:]}, nil
}

func (l *RequestLog) sync() error {
	f, err := l.root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(filesync.File(f), f.Close())
}
