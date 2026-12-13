package v2index

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"os"
)

const (
	baseName  = "find-index"
	baseMagic = "V2FIND\x00\x01"
)

var errBase = errors.New("invalid native Find index")

func readBase(ctx context.Context, root *os.Root, digest string, count, maxNameBytes int) ([]string, error) {
	info, err := root.Lstat(baseName)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errBase
	}
	file, err := root.Open(baseName)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	header := baseMagic + digest
	prefix := make([]byte, len(header))
	raw := bufio.NewReader(file)
	if _, err := io.ReadFull(raw, prefix); err != nil || string(prefix) != header {
		return nil, errBase
	}

	sum := sha256.New()
	rows := io.TeeReader(raw, sum)
	var size [4]byte
	if _, err := io.ReadFull(rows, size[:]); err != nil {
		return nil, err
	}
	npaths := binary.BigEndian.Uint32(size[:])
	if uint64(npaths) > uint64(count) || count > 0 && npaths == 0 {
		return nil, errBase
	}
	paths := make([]string, 0, min(int(npaths), 1024))
	var name []byte
	for range npaths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, err := io.ReadFull(rows, size[:]); err != nil {
			return nil, err
		}
		n := binary.BigEndian.Uint32(size[:])
		if uint64(n) > uint64(maxNameBytes) {
			return nil, errBase
		}
		if cap(name) < int(n) {
			name = make([]byte, int(n))
		}
		name = name[:int(n)]
		if _, err := io.ReadFull(rows, name); err != nil {
			return nil, err
		}
		path := string(name)
		if len(paths) != 0 && paths[len(paths)-1] >= path {
			return nil, errBase
		}
		paths = append(paths, path)
	}
	var checksum [sha256.Size]byte
	if _, err := io.ReadFull(raw, checksum[:]); err != nil || !bytes.Equal(checksum[:], sum.Sum(nil)) {
		return nil, errBase
	}
	if _, err := raw.ReadByte(); err != io.EOF {
		return nil, errBase
	}
	return paths, nil
}

func writeBase(ctx context.Context, root *os.Root, digest string, paths []string) error {
	temp := baseName + "." + rand.Text()
	file, err := root.OpenFile(temp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer root.Remove(temp)
	defer file.Close()
	buf := bufio.NewWriter(file)
	if _, err := buf.WriteString(baseMagic + digest); err != nil {
		return err
	}
	sum := sha256.New()
	rows := io.MultiWriter(buf, sum)
	var size [4]byte
	binary.BigEndian.PutUint32(size[:], uint32(len(paths)))
	if _, err := rows.Write(size[:]); err != nil {
		return err
	}
	for _, path := range paths {
		if err := ctx.Err(); err != nil {
			return err
		}
		binary.BigEndian.PutUint32(size[:], uint32(len(path)))
		if _, err := rows.Write(size[:]); err != nil {
			return err
		}
		if _, err := io.WriteString(rows, path); err != nil {
			return err
		}
	}
	if _, err := buf.Write(sum.Sum(nil)); err != nil {
		return err
	}
	if err := buf.Flush(); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return root.Rename(temp, baseName)
}
