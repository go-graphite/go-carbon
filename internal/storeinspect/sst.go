package storeinspect

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"path/filepath"
	"sort"
	"syscall"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"golang.org/x/time/rate"
)

const maxRecords = 1000000
const maxFiles = 250000
const maxBins = 100000
const maxRanges = 100000

type nameRecord struct {
	Type       string `json:"type"`
	Name       string `json:"name"`
	ID         uint64 `json:"id"`
	Generation uint64 `json:"generation"`
	Seq        uint64 `json:"seq"`
	Kind       uint8  `json:"kind"`
	Policy     string `json:"policy,omitempty"`
}
type bin struct {
	From        uint64  `json:"from_id"`
	CatalogSets uint64  `json:"catalog_set_records"`
	U           float64 `json:"u_bytes_estimate"`
	T           float64 `json:"t_bytes_estimate"`
}
type summary struct {
	Type                string    `json:"type"`
	Mode                string    `json:"mode"`
	Started             time.Time `json:"started"`
	Seconds             float64   `json:"seconds"`
	Files               int       `json:"files"`
	Missing             int       `json:"missing_files"`
	SSTBytes            int64     `json:"sst_bytes"`
	OtherBytes          int64     `json:"unattributed_bytes"`
	ReadBytes           int64     `json:"read_bytes"`
	CatalogSets         uint64    `json:"catalog_set_records"`
	SampleMod           uint64    `json:"sample_mod,omitempty"`
	SampleLive          int       `json:"sample_live"`
	SampleDeleted       int       `json:"sample_deleted"`
	EstimatedNames      uint64    `json:"estimated_names"`
	BinWidth            uint64    `json:"bin_width,omitempty"`
	Bins                []bin     `json:"bins,omitempty"`
	CatalogRangeDeletes int       `json:"catalog_range_deletions"`
	Caveat              string    `json:"caveat"`
}
type deletion struct {
	lo, hi string
	seq    uint64
}
type scanner struct {
	sampleBytes int64
	ctx         context.Context
	limiter     *rate.Limiter
	width, mod  uint64
	sample      map[string]nameRecord
	bins        map[uint64]*bin
	ranges      []deletion
	report      summary
}
type pacedFile struct {
	*os.File
	scan *scanner
}

func (f *pacedFile) ReadAt(p []byte, off int64) (int, error) {
	total := 0
	for len(p) > 0 {
		if err := f.scan.ctx.Err(); err != nil {
			return total, err
		}
		nbytes := min(len(p), 1<<20)
		if f.scan.limiter != nil {
			if err := f.scan.limiter.WaitN(f.scan.ctx, nbytes); err != nil {
				return total, err
			}
		}
		n, err := f.File.ReadAt(p[:nbytes], off)
		f.scan.report.ReadBytes += int64(n)
		total += n
		off += int64(n)
		p = p[n:]
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, io.ErrNoProgress
		}
	}
	return total, nil
}
func nameHash(name []byte) uint64 { h := fnv.New64a(); _, _ = h.Write(name); return h.Sum64() }
func scanMain(ctx context.Context, mode string, args []string, out io.Writer) error {
	f := flag.NewFlagSet("storectl inspect "+mode, flag.ContinueOnError)
	format := f.String("format", "json", "json or table (ids only)")
	dir := f.String("store", "", "directory containing immutable SSTs")
	width := f.Uint64("bin-width", 10000000, "IDs per histogram bin (estimates, not orphan proof)")
	mod := f.Uint64("sample-mod", 1000, "select FNV-1a-64(name) % N == 0")
	mb := f.Int("read-mib-s", 64, "SST read budget in MiB/s (0 unlimited)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if *dir == "" || f.NArg() != 0 || *width == 0 || *mod == 0 || *mb < 0 || *mb > 4096 {
		return errors.New("set -store; bin-width/sample-mod must be positive, read-mib-s 0..4096; no positional arguments")
	}
	if err := checkFormat(*format); err != nil {
		return err
	}
	if mode != "ids" && *format == "table" {
		return errors.New("table expects disk, ids, replicas or paired_bytes JSON")
	}
	s := &scanner{ctx: ctx, width: *width, mod: *mod, sample: map[string]nameRecord{}, bins: map[uint64]*bin{}}
	s.report = summary{Type: "summary", Mode: mode, Started: time.Now().UTC(), Caveat: "Non-pinned persisted SST observation: WAL/memtables excluded; concurrent compaction can omit or double-count records. Missing files are explicit; zero missing files does not establish a snapshot. Byte bins apportion whole SST bytes uniformly across matching endpoint ID ranges; mixed-keyspace SSTs are unattributed. Catalog sets count physical versions, not distinct live names. Never use these estimates to delete IDs; use reclaim-orphans dry run for fenced reference analysis."}
	if mode == "names" {
		s.report.SampleMod = *mod
	} else {
		s.report.BinWidth = *width
	}
	if *mb > 0 {
		s.limiter = rate.NewLimiter(rate.Limit(*mb)*(1<<20), 1<<20)
	}
	d, err := os.Open(*dir)
	if err != nil {
		return err
	}
	defer d.Close()
	var files []string
	for {
		entries, e := d.ReadDir(1024)
		if e != nil && !errors.Is(e, io.EOF) {
			return e
		}
		for _, entry := range entries {
			if filepath.Ext(entry.Name()) != ".sst" {
				continue
			}
			if entry.Type()&os.ModeSymlink != 0 {
				return fmt.Errorf("refusing SST symlink %s", entry.Name())
			}
			files = append(files, entry.Name())
			if len(files) > maxFiles {
				return errors.New("SST file limit exceeded")
			}
		}
		if errors.Is(e, io.EOF) {
			break
		}
	}
	if len(files) == 0 {
		return errors.New("no SST files")
	}
	sort.Strings(files)
	for _, name := range files {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.scanFile(filepath.Join(*dir, name), mode); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				s.report.Missing++
				continue
			}
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	enc := json.NewEncoder(out)
	if mode == "names" {
		names := make([]string, 0, len(s.sample))
		for n := range s.sample {
			names = append(names, n)
		}
		sort.Strings(names)
		// Point deletes and cross-file catalog range deletes obey sequence order.
		for _, r := range s.ranges {
			for i := sort.SearchStrings(names, r.lo); i < len(names) && names[i] < r.hi; i++ {
				v := s.sample[names[i]]
				if v.Seq <= r.seq {
					v.Kind = uint8(pebble.InternalKeyKindDelete)
					v.Seq = r.seq
					s.sample[names[i]] = v
				}
			}
		}
		for _, n := range names {
			r := s.sample[n]
			if r.Kind == uint8(pebble.InternalKeyKindSet) {
				s.report.SampleLive++
			} else {
				s.report.SampleDeleted++
			}
			if err := enc.Encode(r); err != nil {
				return err
			}
		}
		s.report.EstimatedNames = uint64(s.report.SampleLive) * s.mod
	} else {
		for _, b := range s.bins {
			s.report.Bins = append(s.report.Bins, *b)
		}
		sort.Slice(s.report.Bins, func(i, j int) bool { return s.report.Bins[i].From < s.report.Bins[j].From })
	}
	s.report.Seconds = time.Since(s.report.Started).Seconds()
	return writeResult(out, *format, s.report)
}
func (s *scanner) getBin(id uint64) (*bin, error) {
	key := id / s.width
	if b := s.bins[key]; b != nil {
		return b, nil
	}
	if len(s.bins) >= maxBins {
		return nil, errors.New("ID bin limit exceeded; increase bin-width")
	}
	b := &bin{From: key * s.width}
	s.bins[key] = b
	return b, nil
}
func idKey(k []byte) (byte, uint64, uint32, bool) {
	if len(k) >= 9 && k[0] == 'u' {
		return 'u', binary.BigEndian.Uint64(k[1:9]), 0, true
	}
	if len(k) >= 14 && k[0] == 't' && k[5] == 'u' {
		return 't', binary.BigEndian.Uint64(k[6:14]), binary.BigEndian.Uint32(k[1:5]), true
	}
	return 0, 0, 0, false
}
func (s *scanner) addBytes(first, last []byte, size int64) error {
	kind, lo, bucket, ok := idKey(first)
	k2, hi, b2, ok2 := idKey(last)
	if !ok || !ok2 || kind != k2 || bucket != b2 || hi < lo {
		s.report.OtherBytes += size
		return nil
	}
	if hi/s.width-lo/s.width >= maxBins {
		return errors.New("SST spans too many bins; increase bin-width")
	}
	for n := lo / s.width; ; n++ {
		start := max(lo, n*s.width)
		end := hi
		if n < hi/s.width {
			end = (n+1)*s.width - 1
		}
		b, err := s.getBin(start)
		if err != nil {
			return err
		}
		amount := float64(size) * (float64(end-start) + 1) / (float64(hi-lo) + 1)
		if kind == 'u' {
			b.U += amount
		} else {
			b.T += amount
		}
		if n == hi/s.width {
			break
		}
	}
	return nil
}
func (s *scanner) scanFile(path, mode string) error {
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	file := &pacedFile{File: os.NewFile(uintptr(fd), path), scan: s}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return err
	}
	if !info.Mode().IsRegular() {
		file.Close()
		return errors.New("SST is not regular")
	}
	readable, err := sstable.NewSimpleReadable(file)
	if err != nil {
		file.Close()
		return err
	}
	rd, err := sstable.NewReader(readable, sstable.ReaderOptions{Filters: map[string]sstable.FilterPolicy{"rocksdb.BuiltinBloomFilter": bloom.FilterPolicy(10)}}, sstable.Mergers{"go-carbon.chunks.exact.v1": nil, "go-carbon.chunks.v1": nil})
	if err != nil {
		file.Close()
		return err
	}
	defer rd.Close()
	s.report.Files++
	s.report.SSTBytes += info.Size()
	it, err := rd.NewIter(nil, nil)
	if err != nil {
		return err
	}
	var first, last []byte
	if k, _ := it.First(); k != nil {
		first = bytes.Clone(k.UserKey)
	}
	if k, _ := it.Last(); k != nil {
		last = bytes.Clone(k.UserKey)
	}
	err = errors.Join(it.Error(), it.Close())
	if err != nil {
		return err
	}
	if mode == "ids" {
		if err := s.addBytes(first, last, info.Size()); err != nil {
			return err
		}
	}
	// Range tombstones can cover the catalog even if point endpoints do not.
	if mode == "names" && rd.Properties.NumRangeDeletions > 0 {
		ri, e := rd.NewRawRangeDelIter()
		if e != nil {
			return e
		}
		if ri != nil {
			for span := ri.SeekGE([]byte("m/")); span != nil && bytes.Compare(span.Start, []byte("m0")) < 0; span = ri.Next() {
				if len(s.ranges) >= maxRanges {
					ri.Close()
					return errors.New("catalog range deletion limit exceeded")
				}
				lo := max(string(span.Start), "m/")
				hi := min(string(span.End), "m0")
				// Strip the catalog prefix; m0 is the exclusive upper sentinel.
				lower := ""
				if len(lo) > 2 {
					lower = lo[2:]
				}
				upper := "\xff"
				if hi != "m0" {
					upper = hi[2:]
				}
				s.ranges = append(s.ranges, deletion{lower, upper, span.LargestSeqNum()})
			}
			e = errors.Join(ri.Error(), ri.Close())
			if e != nil {
				return e
			}
		}
	}
	s.report.CatalogRangeDeletes = len(s.ranges)
	if bytes.Compare(first, []byte("m0")) >= 0 || bytes.Compare(last, []byte("m/")) < 0 {
		return nil
	}
	ci, err := rd.NewIter([]byte("m/"), []byte("m0"))
	if err != nil {
		return err
	}
	defer ci.Close()
	for k, lv := ci.SeekGE([]byte("m/"), 0); k != nil; k, lv = ci.Next() {
		if err := s.ctx.Err(); err != nil {
			return err
		}
		if !bytes.HasPrefix(k.UserKey, []byte("m/")) {
			return errors.New("catalog iterator escaped bounds")
		}
		name := k.UserKey[2:]
		if len(name) > 1024 {
			return errors.New("catalog name exceeds 1024 byte bound")
		}
		set := k.Kind() == pebble.InternalKeyKindSet
		if set {
			s.report.CatalogSets++
		}
		if mode == "names" && nameHash(name)%s.mod != 0 {
			continue
		}
		if mode == "names" {
			if old, ok := s.sample[string(name)]; ok && old.Seq >= k.SeqNum() {
				continue
			}
		}
		if !set && k.Kind() != pebble.InternalKeyKindDelete && k.Kind() != pebble.InternalKeyKindSingleDelete {
			return fmt.Errorf("unsupported catalog key kind %s", k.Kind())
		}
		r := nameRecord{Type: "name", Name: string(name), Seq: k.SeqNum(), Kind: uint8(k.Kind())}
		if set {
			v, _, e := lv.Value(nil)
			if e != nil {
				return e
			}
			m, e := chunkstore.DecodeCatalogRecord(string(name), v)
			if e != nil {
				return e
			}
			r.ID = m.ID
			r.Generation = m.Generation
			if mode == "names" {
				policy := m.MetricConfig
				policy.Name = ""
				p, e := json.Marshal(policy)
				if e != nil {
					return e
				}
				r.Policy = fmt.Sprintf("%x", sha256.Sum256(p))
			} else {
				b, e := s.getBin(m.ID)
				if e != nil {
					return e
				}
				b.CatalogSets++
			}
		}
		if mode == "names" {
			if _, exists := s.sample[r.Name]; !exists && len(s.sample) >= maxRecords {
				return errors.New("sample record limit exceeded; increase sample-mod")
			}
			old := s.sample[r.Name]
			s.sampleBytes += int64(2*len(r.Name) + len(r.Policy) + 256)
			if old.Name != "" {
				s.sampleBytes -= int64(2*len(old.Name) + len(old.Policy) + 256)
			}
			if s.sampleBytes > 256<<20 {
				return errors.New("sample memory budget exceeded; increase sample-mod")
			}
			s.sample[r.Name] = r
		}
	}
	return ci.Error()
}
