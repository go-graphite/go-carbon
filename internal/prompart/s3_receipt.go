package prompart

import (
	"bytes"
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"os"

	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const (
	s3ReceiptMagic    = "GCPS3R01"
	s3ReceiptSuffix   = ".verified"
	s3ReceiptHeader   = 8 + 32 + 40 + sha256.Size
	s3FrameRecord     = 8 + sha256.Size
	maxS3FrameRecords = 1 << 19
)

type s3FrameRecordData struct {
	offset int64
	digest v2part.Digest
}

type s3Receipt struct {
	key      v2part.Digest
	identity indexFileIdentity
	frames   []s3FrameRecordData
}

// The key includes the publication pin, object key and expected SHA-256.
// File identity detects replacement and in-place changes, including changes
// that preserve mtime. The checksum protects the generated frame table.
func (r s3Receipt) encode() []byte {
	b := make([]byte, 0, s3ReceiptHeader+len(r.frames)*s3FrameRecord)
	b = append(b, s3ReceiptMagic...)
	b = append(b, r.key[:]...)
	b, _ = binary.Append(b, binary.LittleEndian, r.identity)
	for _, frame := range r.frames {
		b = binary.LittleEndian.AppendUint64(b, uint64(frame.offset))
		b = append(b, frame.digest[:]...)
	}
	checksum := sha256.Sum256(b)
	return append(b, checksum[:]...)
}

func readS3Receipt(root *os.Root, name string, key v2part.Digest) (s3Receipt, bool) {
	const limit = s3ReceiptHeader + maxS3FrameRecords*s3FrameRecord
	f, err := openIndexReceipt(root, name+s3ReceiptSuffix)
	if err != nil {
		return s3Receipt{}, false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() < s3ReceiptHeader || info.Size() > limit ||
		(info.Size()-s3ReceiptHeader)%s3FrameRecord != 0 {
		return s3Receipt{}, false
	}
	b, err := io.ReadAll(io.LimitReader(f, info.Size()+1))
	if err != nil || int64(len(b)) != info.Size() || string(b[:8]) != s3ReceiptMagic || !bytes.Equal(b[8:40], key[:]) {
		return s3Receipt{}, false
	}
	body := b[:len(b)-sha256.Size]
	checksum := sha256.Sum256(body)
	if !bytes.Equal(b[len(body):], checksum[:]) {
		return s3Receipt{}, false
	}
	r := s3Receipt{key: key}
	n, err := binary.Decode(body[40:], binary.LittleEndian, &r.identity)
	if err != nil {
		return s3Receipt{}, false
	}
	records := body[40+n:]
	r.frames = make([]s3FrameRecordData, len(records)/s3FrameRecord)
	for i := range r.frames {
		at := i * s3FrameRecord
		r.frames[i].offset = int64(binary.LittleEndian.Uint64(records[at:]))
		copy(r.frames[i].digest[:], records[at+8:at+s3FrameRecord])
	}
	return r, true
}

// Sync each verified file before its receipt becomes restart-visible.
// During the sync the file stays pinned and charged against the cache budget.
func (c *s3Cache) saveReceipts() {
	defer close(c.done)
	for range c.wake {
		for c.saveNextReceipt() {
		}
	}
}

func (c *s3Cache) saveNextReceipt() bool {
	c.mu.Lock()
	pending := c.receipts.Front()
	if pending == nil {
		c.mu.Unlock()
		return false
	}
	node := c.receipts.Remove(pending).(*list.Element)
	entry := node.Value.(*s3CacheEntry)
	entry.queued = nil
	c.pin(entry)
	c.mu.Unlock()

	err := c.syncReceipt(entry)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.unpin(entry)
	if err != nil || entry.invalid {
		err = errors.Join(err, c.invalidate(node))
		if c.syncErr == nil {
			c.syncErr = err
		}
	}
	return true
}

func (c *s3Cache) syncReceipt(entry *s3CacheEntry) (err error) {
	f, err := openIndexReceipt(c.root, entry.name)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if err := filesync.File(f); err != nil {
		return err
	}
	id, err := identifyIndexFile(f)
	if err != nil {
		return err
	}
	if id != entry.receipt.identity {
		// The receipt never becomes visible for a changed file.
		return errors.New("S3 cache object changed before receipt sync")
	}
	return writeInventoryFile(c.root, entry.name+s3ReceiptSuffix, entry.receipt.encode())
}
