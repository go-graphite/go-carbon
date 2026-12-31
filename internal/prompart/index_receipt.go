package prompart

import (
	"encoding/json"
	"errors"
	"io"
	"os"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const (
	indexReceiptVersion = 1
	indexReceiptSuffix  = ".verified"
	maxIndexReceiptSize = 2048
)

type indexFileIdentity struct {
	Device, Inode uint64
	Size          int64
	Mtime, Ctime  int64
}

// The descriptor pins the canonical index bytes. Identities bind verification
// to the opened files on this filesystem. Ctime detects writes even if the
// caller restores mtime. A copy must be verified on its destination.
type indexReceipt struct {
	Version     int
	Descriptor  v2part.Digest
	Canonical   indexFileIdentity
	Image       indexFileIdentity
	ImageSHA256 v2part.Digest
}

func readIndexReceipt(root *os.Root, name string) (indexReceipt, bool) {
	var receipt indexReceipt
	f, err := openIndexReceipt(root, name)
	if err != nil {
		return receipt, false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxIndexReceiptSize {
		return receipt, false
	}
	data, err := io.ReadAll(io.LimitReader(f, maxIndexReceiptSize+1))
	ok := err == nil && len(data) <= maxIndexReceiptSize && json.Unmarshal(data, &receipt) == nil
	return receipt, ok
}

func writeIndexReceipt(root *os.Root, name string, receipt indexReceipt) error {
	data, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	if len(data) > maxIndexReceiptSize {
		return errors.New("Prometheus index receipt too large")
	}
	if err := writeInventoryFile(root, name, data); err != nil {
		return err
	}
	return syncDirectory(root)
}

func (r indexReceipt) checkFiles(canonical, image *os.File) error {
	current, err := identifyIndexFile(canonical)
	if err != nil {
		return err
	}
	local, err := identifyIndexFile(image)
	if err != nil {
		return err
	}
	if r.Canonical != current || r.Image != local {
		return errors.New("Prometheus index files changed during verification")
	}
	return nil
}
