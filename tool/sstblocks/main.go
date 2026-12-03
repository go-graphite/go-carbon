// sstblocks inspects standalone SST metadata without opening a database.
package main

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/cockroachdb/pebble/sstable"
	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
)

const mib = 1 << 20

type blocks struct {
	TopIndex       uint64 `json:"top_index"`
	IndexPartition uint64 `json:"index_partition"`
	Filter         uint64 `json:"filter"`
	Properties     uint64 `json:"properties"`
	MetaIndex      uint64 `json:"meta_index"`
}

func (b blocks) largest() uint64 {
	return max(b.TopIndex, b.IndexPartition, b.Filter, b.Properties, b.MetaIndex)
}

type fileReport struct {
	Kind                  string `json:"kind"`
	File                  string `json:"file"`
	Size                  uint64 `json:"size"`
	TopLevelIndexSize     uint64 `json:"top_level_index_size"`
	IndexSize             uint64 `json:"index_size"`
	IndexPartitions       uint64 `json:"index_partitions"`
	FilterSize            uint64 `json:"filter_size"`
	NumDataBlocks         uint64 `json:"num_data_blocks"`
	ExternalFormatVersion uint32 `json:"external_format_version"`
	GlobalSeqNum          uint64 `json:"global_seq_num"`
	Disk                  blocks `json:"disk_bytes"`
	Decoded               blocks `json:"decoded_bytes"`
	Error                 string `json:"error,omitempty"`
}

type summary struct {
	Kind      string      `json:"kind"`
	Count     int         `json:"count"`
	Errors    int         `json:"errors"`
	Vanished  int         `json:"vanished"`
	TotalSize uint64      `json:"total_size"`
	OverMiB   map[int]int `json:"files_over_mib"`
	Max       fileReport  `json:"max"`
}

func maxBlocks(a, b blocks) blocks {
	return blocks{max(a.TopIndex, b.TopIndex), max(a.IndexPartition, b.IndexPartition), max(a.Filter, b.Filter), max(a.Properties, b.Properties), max(a.MetaIndex, b.MetaIndex)}
}

func (s *summary) add(r fileReport) {
	s.Count++
	s.TotalSize += r.Size
	for _, n := range []int{128, 256, 284, 512, 1024} {
		if r.Decoded.largest() > uint64(n)*mib {
			s.OverMiB[n]++
		}
	}
	m := &s.Max
	m.Size = max(m.Size, r.Size)
	m.TopLevelIndexSize = max(m.TopLevelIndexSize, r.TopLevelIndexSize)
	m.IndexSize = max(m.IndexSize, r.IndexSize)
	m.IndexPartitions = max(m.IndexPartitions, r.IndexPartitions)
	m.FilterSize = max(m.FilterSize, r.FilterSize)
	m.NumDataBlocks = max(m.NumDataBlocks, r.NumDataBlocks)
	m.Disk = maxBlocks(m.Disk, r.Disk)
	m.Decoded = maxBlocks(m.Decoded, r.Decoded)
}

type handle struct{ offset, length uint64 }

func readHandle(b []byte) (handle, []byte, error) {
	o, n := binary.Uvarint(b)
	if n <= 0 {
		return handle{}, nil, errors.New("invalid block offset")
	}
	b = b[n:]
	l, n := binary.Uvarint(b)
	if n <= 0 {
		return handle{}, nil, errors.New("invalid block length")
	}
	return handle{o, l}, b[n:], nil
}

func checkHandle(f *os.File, h handle) error {
	st, err := f.Stat()
	if err != nil {
		return err
	}
	size := uint64(st.Size())
	if h.offset > size || size-h.offset < 5 || h.length > size-h.offset-5 {
		return errors.New("block handle outside file")
	}
	return nil
}

// blockLength only reads a compression byte and at most ten payload bytes.
// Snappy and Pebble's Zstd encoding both prefix the decompressed length.
func blockLength(f *os.File, h handle) (uint64, byte, error) {
	if err := checkHandle(f, h); err != nil {
		return 0, 0, err
	}
	var typ [1]byte
	if _, err := f.ReadAt(typ[:], int64(h.offset+h.length)); err != nil {
		return 0, 0, err
	}
	if typ[0] == 0 {
		return h.length, 0, nil
	}
	if typ[0] != 1 && typ[0] != 7 {
		return 0, 0, fmt.Errorf("unsupported compression %d", typ[0])
	}
	var prefix [10]byte
	n := min(h.length, uint64(len(prefix)))
	if _, err := f.ReadAt(prefix[:n], int64(h.offset)); err != nil {
		return 0, 0, err
	}
	l, used := binary.Uvarint(prefix[:n])
	if used <= 0 {
		return 0, 0, errors.New("invalid decompressed length")
	}
	return l, typ[0], nil
}

// readBlock is used for the metaindex and top index only. Lower index blocks
// need only their length prefixes; data blocks and filter payloads are not read.
func readBlock(f *os.File, h handle) ([]byte, error) {
	n, typ, err := blockLength(f, h)
	if err != nil {
		return nil, err
	}
	// Bound allocations even for corrupt input. Lengths above this limit can
	// still be measured by blockLength, but cannot be walked for partitions.
	if n > 2<<30 || h.length > 2<<30 {
		return nil, errors.New("metadata walk exceeds 2 GiB allocation limit")
	}
	b := make([]byte, h.length)
	if _, err = f.ReadAt(b, int64(h.offset)); err != nil {
		return nil, err
	}
	switch typ {
	case 0:
		return b, nil
	case 1:
		return snappy.Decode(nil, b)
	case 7:
		_, prefix := binary.Uvarint(b)
		d, err := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(2<<30))
		if err != nil {
			return nil, err
		}
		defer d.Close()
		return d.DecodeAll(b[prefix:], nil)
	default:
		return nil, errors.New("unsupported compression")
	}
}

// walkBlock decodes LevelDB block entries, excluding the restart array.
// Index keys are not needed, avoiding a key allocation for every partition.
func walkBlock(b []byte, keys bool, visit func([]byte, []byte) error) error {
	if len(b) < 4 {
		return errors.New("short metadata block")
	}
	restarts := uint64(binary.LittleEndian.Uint32(b[len(b)-4:]))
	if restarts > uint64((len(b)-4)/4) {
		return errors.New("invalid restart count")
	}
	b = b[:len(b)-4-int(restarts)*4]
	var key []byte
	for len(b) > 0 {
		shared, n := binary.Uvarint(b)
		if n <= 0 {
			return errors.New("invalid shared length")
		}
		b = b[n:]
		unshared, n := binary.Uvarint(b)
		if n <= 0 {
			return errors.New("invalid key length")
		}
		b = b[n:]
		value, n := binary.Uvarint(b)
		if n <= 0 {
			return errors.New("invalid value length")
		}
		b = b[n:]
		if unshared > uint64(len(b)) || value > uint64(len(b))-unshared {
			return errors.New("entry outside metadata block")
		}
		if keys {
			if shared > uint64(len(key)) {
				return errors.New("invalid shared prefix")
			}
			key = append(key[:shared], b[:unshared]...)
		}
		if err := visit(key, b[unshared:unshared+value]); err != nil {
			return err
		}
		b = b[unshared+value:]
	}
	return nil
}

func inspect(path, merger string) (r fileReport, err error) {
	r.Kind, r.File = "file", filepath.Base(path)
	f, err := os.Open(path)
	if err != nil {
		return r, err
	}
	readable, err := sstable.NewSimpleReadable(f)
	if err != nil {
		_ = f.Close()
		return r, err
	}
	// The vendored reader validates footer, metaindex and properties. No DB
	// instance, lock, WAL replay, data iterator or filesystem writer is used.
	reader, err := sstable.NewReader(readable, sstable.ReaderOptions{MergerName: merger}, sstable.Mergers{
		"go-carbon.chunks.v1": nil, "go-carbon.chunks.exact.v1": nil,
	})
	if err != nil {
		return r, err
	} // NewReader closes readable on failure.
	defer func() { err = errors.Join(err, reader.Close()) }()
	r.Size = uint64(readable.Size())
	p := reader.Properties
	r.TopLevelIndexSize, r.IndexSize, r.IndexPartitions = p.TopLevelIndexSize, p.IndexSize, p.IndexPartitions
	r.FilterSize, r.NumDataBlocks = p.FilterSize, p.NumDataBlocks
	r.ExternalFormatVersion, r.GlobalSeqNum = p.ExternalFormatVersion, p.GlobalSeqNum
	footer := make([]byte, 53)
	if _, err = f.ReadAt(footer, int64(r.Size)-53); err != nil {
		return r, err
	}
	if string(footer[45:]) == "\x57\xfb\x80\x8b\x24\x75\x47\xdb" {
		footer = footer[5:]
	} else {
		footer = footer[1:]
	}
	meta, rest, err := readHandle(footer)
	if err != nil {
		return r, err
	}
	index, _, err := readHandle(rest)
	if err != nil {
		return r, err
	}
	r.Disk.MetaIndex = meta.length
	r.Decoded.MetaIndex, _, err = blockLength(f, meta)
	if err != nil {
		return r, err
	}
	mb, err := readBlock(f, meta)
	if err != nil {
		return r, err
	}
	err = walkBlock(mb, true, func(k, v []byte) error {
		var disk, decoded *uint64
		switch {
		case string(k) == "rocksdb.properties":
			disk, decoded = &r.Disk.Properties, &r.Decoded.Properties
		case strings.HasPrefix(string(k), "fullfilter.") || strings.HasPrefix(string(k), "filter."):
			disk, decoded = &r.Disk.Filter, &r.Decoded.Filter
		default:
			return nil
		}
		h, _, e := readHandle(v)
		if e != nil {
			return e
		}
		*disk = h.length
		*decoded, _, e = blockLength(f, h)
		return e
	})
	if err != nil {
		return r, err
	}
	n, _, err := blockLength(f, index)
	if err != nil {
		return r, err
	}
	if p.IndexPartitions == 0 {
		r.Disk.IndexPartition, r.Decoded.IndexPartition = index.length, n
		return r, nil
	}
	r.Disk.TopIndex, r.Decoded.TopIndex = index.length, n
	top, err := readBlock(f, index)
	if err != nil {
		return r, err
	}
	var partitions uint64
	err = walkBlock(top, false, func(_, v []byte) error {
		h, _, e := readHandle(v)
		if e != nil {
			return e
		}
		n, _, e := blockLength(f, h)
		if e != nil {
			return e
		}
		r.Disk.IndexPartition = max(r.Disk.IndexPartition, h.length)
		r.Decoded.IndexPartition = max(r.Decoded.IndexPartition, n)
		partitions++
		return nil
	})
	if err == nil && partitions != p.IndexPartitions {
		err = fmt.Errorf("partition count %d differs from property %d", partitions, p.IndexPartitions)
	}
	return r, err
}

func run(out io.Writer, dir, merger string) error {
	paths, err := filepath.Glob(filepath.Join(dir, "*.sst"))
	if err != nil {
		return err
	}
	if len(paths) == 0 {
		return errors.New("no SST files found")
	}
	enc := json.NewEncoder(out)
	s := summary{Kind: "summary", OverMiB: map[int]int{128: 0, 256: 0, 284: 0, 512: 0, 1024: 0}}
	for _, path := range paths {
		r, e := inspect(path, merger)
		if errors.Is(e, os.ErrNotExist) {
			s.Vanished++
			continue
		}
		if e != nil {
			r.Error = e.Error()
			s.Errors++
		} else {
			s.add(r)
		}
		if err = enc.Encode(r); err != nil {
			return err
		}
	}
	if err = enc.Encode(s); err != nil {
		return err
	}
	if s.Errors > 0 {
		return fmt.Errorf("%d SST files could not be inspected", s.Errors)
	}
	return nil
}

func main() {
	dir := flag.String("dir", "", "directory containing SST files (nonrecursive)")
	merger := flag.String("merger", "", "additional accepted merger name; no merge functions are called")
	flag.Parse()
	if *dir == "" {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(os.Stdout, *dir, *merger); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
