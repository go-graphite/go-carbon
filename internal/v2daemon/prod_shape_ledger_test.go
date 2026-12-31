package v2daemon

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/cockroachdb/pebble/sstable"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

type prodShapePartBytes struct {
	data, metadata, allocated uint64
	outputs, inputs           uint64
}

type prodShapeLedger struct {
	mu     sync.Mutex
	levels map[v2part.Digest]int
	bytes  map[int]prodShapePartBytes
	err    error
}

func newProdShapeLedger() *prodShapeLedger {
	return &prodShapeLedger{levels: map[v2part.Digest]int{}, bytes: map[int]prodShapePartBytes{}}
}

func (l *prodShapeLedger) partWritten(path string, d v2part.Descriptor, inputs []v2part.Descriptor) {
	data, allocated, err := prodShapePartSize(path)
	l.mu.Lock()
	defer l.mu.Unlock()
	if err != nil {
		l.err = errors.Join(l.err, err)
		return
	}
	if data > d.Bytes {
		l.err = fmt.Errorf("part data size %d exceeds file size %d", data, d.Bytes)
		return
	}
	level := 0
	for _, input := range inputs {
		if input.SHA256 == (v2part.Digest{}) {
			level = max(level, 1) // an in-memory first-seal input has no file digest
			continue
		}
		depth, ok := l.levels[input.SHA256]
		if !ok {
			l.err = fmt.Errorf("unobserved merge input %x", input.SHA256)
			return
		}
		level = max(level, depth+1)
	}
	l.levels[d.SHA256] = level
	count := l.bytes[level]
	count.data += data
	count.metadata += d.Bytes - data
	count.allocated += allocated
	count.outputs++
	count.inputs += uint64(len(inputs))
	l.bytes[level] = count
}

func prodShapePartSize(path string) (data, allocated uint64, err error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, 0, err
	}
	stat, err := file.Stat()
	if err != nil {
		return 0, 0, errors.Join(err, file.Close())
	}
	readable, err := sstable.NewSimpleReadable(file)
	if err != nil {
		return 0, 0, errors.Join(err, file.Close())
	}
	r, err := sstable.NewReader(readable, sstable.ReaderOptions{})
	if err != nil {
		return 0, 0, err
	}
	return r.Properties.DataSize, uint64(stat.Sys().(*syscall.Stat_t).Blocks) * 512, r.Close()
}

func (l *prodShapeLedger) snapshot(b *testing.B) map[int]prodShapePartBytes {
	b.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		b.Fatal(l.err)
	}
	return maps.Clone(l.bytes)
}

type prodShapeFile struct {
	kind string
	size uint64
}

// WAL/LSM totals come from Pebble. Here we count new or grown sidecars,
// manifest files, dictionary and discovery files between stage boundaries.
func prodShapeMetadataFiles(b *testing.B, root string) map[string]prodShapeFile {
	b.Helper()
	files := map[string]prodShapeFile{}
	err := filepath.WalkDir(root, func(path string, e fs.DirEntry, err error) error {
		if errors.Is(err, os.ErrNotExist) {
			return nil // a completed background merge can retire files
		}
		if err != nil || e.IsDir() {
			return err
		}
		name := e.Name()
		var kind string
		switch {
		case strings.HasSuffix(name, ".descriptor"):
			kind = "part-sidecars"
		case strings.HasPrefix(name, "MANIFEST-"):
			kind = "pebble-manifest"
		case strings.Contains(path, "/dict/"):
			kind = "dictionary"
		case strings.Contains(path, "/journal/"), strings.Contains(path, "/discovery/"):
			kind = "catalog"
		default:
			return nil
		}
		info, err := e.Info()
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		files[path] = prodShapeFile{kind, uint64(info.Size())}
		return nil
	})
	if err != nil {
		b.Fatal(err)
	}
	return files
}

type prodShapeIOBytes struct {
	dirtied, cancelled, written uint64
}

// Linux task I/O accounting attributes dirtying and discarded writes to the
// test process. It is an aggregate estimate, excluding filesystem journals
// and device firmware amplification.
func prodShapeIO(b testing.TB) prodShapeIOBytes {
	b.Helper()
	data, err := os.ReadFile("/proc/self/io")
	if errors.Is(err, os.ErrNotExist) {
		return prodShapeIOBytes{}
	}
	if err != nil {
		b.Fatal(err)
	}
	var result prodShapeIOBytes
	for line := range strings.SplitSeq(string(data), "\n") {
		key, value, _ := strings.Cut(line, ": ")
		switch key {
		case "write_bytes", "cancelled_write_bytes", "wchar":
			n, err := strconv.ParseUint(value, 10, 64)
			if err != nil {
				b.Fatal(err)
			}
			switch key {
			case "write_bytes":
				result.dirtied = n
			case "cancelled_write_bytes":
				result.cancelled = n
			case "wchar":
				result.written = n
			}
		}
	}
	return result
}

func (l *prodShapeLedger) report(b *testing.B, points uint64, beforeParts map[int]prodShapePartBytes, beforeFiles, afterFiles map[string]prodShapeFile, before, after v2core.Observation, beforeIO, afterIO prodShapeIOBytes) {
	report := func(kind string, bytes uint64) {
		b.ReportMetric(float64(bytes)/float64(points), kind+"-B/point")
	}
	report("l0", after.L0RunBytes-before.L0RunBytes)
	report("frontier-wal", after.PebbleWALBytes-before.PebbleWALBytes)
	report("frontier-lsm", after.PebbleFlushBytes-before.PebbleFlushBytes+after.CompactedBytes-before.CompactedBytes)
	for level, count := range l.snapshot(b) {
		old := beforeParts[level]
		kind := "seal"
		if level > 0 {
			kind = fmt.Sprintf("merge-L%d", level)
		}
		report(kind+"-data", count.data-old.data)
		report(kind+"-index-meta", count.metadata-old.metadata)
		report(kind+"-allocated", count.allocated-old.allocated)
		b.ReportMetric(float64(count.outputs-old.outputs), kind+"-outputs")
		if level > 0 {
			b.ReportMetric(float64(count.inputs-old.inputs), kind+"-inputs")
		}
	}
	files := map[string]uint64{"dictionary": 0, "part-sidecars": 0, "pebble-manifest": 0, "catalog": 0}
	for path, file := range afterFiles {
		if old := beforeFiles[path]; file.size > old.size {
			files[file.kind] += file.size - old.size
		}
	}
	for kind, n := range files {
		report(kind, n)
	}
	if afterIO.written != 0 {
		report("process-write", afterIO.written-beforeIO.written)
	}
	if afterIO.dirtied != 0 {
		dirtied := afterIO.dirtied - beforeIO.dirtied
		cancelled := afterIO.cancelled - beforeIO.cancelled
		report("kernel-dirtied", dirtied)
		report("kernel-net", dirtied-min(dirtied, cancelled))
	}
}
