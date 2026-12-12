package v2dict

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/go-graphite/go-carbon/internal/namefp"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func openTest(t *testing.T, dir string, opt Options) *Dict {
	t.Helper()
	d, err := Open(dir, opt)
	must(t, err)
	t.Cleanup(func() { must(t, d.Close()) })
	return d
}

func assign(t *testing.T, d *Dict, group string, shard uint16, name string, want uint32) {
	t.Helper()
	id, err := d.Assign(group, shard, name)
	must(t, err)
	if id != want {
		t.Fatalf("Assign(%q) = %d, want %d", name, id, want)
	}
}

func lookup(t *testing.T, d *Dict, group string, shard uint16, name string, want uint32, found bool) {
	t.Helper()
	id, ok, err := d.Lookup(group, shard, name)
	if err != nil || ok != found || ok && id != want {
		t.Fatalf("Lookup(%q) = (%d, %t, %v), want (%d, %t, nil)", name, id, ok, err, want, found)
	}
}

func reverse(t *testing.T, d *Dict, group string, shard uint16, id uint32, want string) {
	t.Helper()
	name, ok, err := d.LookupID(group, shard, id)
	if err != nil || !ok || name != want {
		t.Fatalf("LookupID(%d) = (%q, %t, %v), want %q", id, name, ok, err, want)
	}
}

func TestFingerprintCollisionDoesNotAliasNames(t *testing.T) {
	dir := t.TempDir()
	d := openTest(t, dir, Options{})
	d.fingerprint = func([]byte) namefp.Fingerprint { return namefp.Fingerprint{Hash: 1, Route: 1} }
	assign(t, d, "example", 29, "sample.z", 0)
	lookup(t, d, "example", 29, "sample.a", 0, false)
	assign(t, d, "example", 29, "sample.a", 1)
	assign(t, d, "example", 29, "sample.z", 0)
	assign(t, d, "example", 29, "sample.z.long", 2)
	assign(t, d, "example", 30, "sample.z", 0)
	assign(t, d, "example/a", 29, "sample.z", 0)
	lookup(t, d, "example", 29, "sample.a", 1, true)
	lookup(t, d, "example", 29, "sample.z", 0, true)
	lookup(t, d, "example", 29, "sample.z.l", 0, false)
	must(t, d.Sync())
	must(t, d.Close())

	d = openTest(t, dir, Options{})
	lookup(t, d, "example", 29, "sample.z", 0, true)
	lookup(t, d, "example", 29, "sample.a", 1, true)
	lookup(t, d, "example", 29, "sample.z.long", 2, true)
	lookup(t, d, "example", 29, "sample.z.l", 0, false)
	reverse(t, d, "example", 29, 1, "sample.a")
	reverse(t, d, "example", 30, 0, "sample.z")
	reverse(t, d, "example/a", 29, 0, "sample.z")
}

func TestReplayAfterProcessExit(t *testing.T) {
	// The child exits without Close, retaining one committed level and a torn
	// staged file. Its uncommitted tail must not affect reopened assignments.
	if dir := os.Getenv("V2DICT_REPLAY_CHILD"); dir != "" {
		d := openTest(t, dir, Options{})
		assign(t, d, "example", 7, "sample.z", 0)
		assign(t, d, "example", 7, "sample.a", 1)
		must(t, d.Sync())
		assign(t, d, "example", 7, "sample.uncommitted", 2)
		if err := d.CheckNames("example", []NameID{{VShard: 7, ID: 2, Name: "sample.uncommitted"}}); err == nil {
			t.Fatal("pending binding passed the committed check")
		}
		must(t, os.WriteFile(filepath.Join(dir, levelTemp), []byte("partial"), 0600))
		os.Exit(0)
	}
	dir := t.TempDir()
	exe, err := os.Executable()
	must(t, err)
	cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestReplayAfterProcessExit$")
	cmd.Env = append(os.Environ(), "V2DICT_REPLAY_CHILD="+dir)
	if data, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("child: %v\n%s", err, data)
	}
	d := openTest(t, dir, Options{})
	assign(t, d, "example", 7, "sample.a", 1)
	assign(t, d, "example", 7, "sample.z", 0)
	lookup(t, d, "example", 7, "sample.uncommitted", 0, false)
	assign(t, d, "example", 7, "sample.new", 2)
	must(t, d.Sync())
	must(t, d.Close())
	d = openTest(t, dir, Options{})
	reverse(t, d, "example", 7, 0, "sample.z")
	reverse(t, d, "example", 7, 1, "sample.a")
	reverse(t, d, "example", 7, 2, "sample.new")
	must(t, d.CheckNames("example", []NameID{
		{VShard: 7, ID: 2, Name: "sample.new"},
		{VShard: 7, ID: 0, Name: "sample.z"},
		{VShard: 7, ID: 1, Name: "sample.a"},
	}))
	if err := d.CheckNames("example", []NameID{{VShard: 7, ID: 2, Name: "sample.uncommitted"}}); err == nil {
		t.Fatal("aborted binding passed the committed check after reopen")
	}
}

func TestMappedAndPortableLevelsAgree(t *testing.T) {
	dir := t.TempDir()
	write := openTest(t, dir, Options{})
	names := make([]string, 81)
	for id := range names {
		// Adjacent IDs have different sorted positions. These keys also make
		// the LZ4 path shrink the front-coded block.
		names[id] = fmt.Sprintf("sample.%03d.%s", (id*13)%len(names), strings.Repeat("compressible.", 36))
		group, local := "example/a", id-8
		if id < 8 {
			group, local = "example", id
		}
		assign(t, write, group, 15, names[id], uint32(local))
	}
	must(t, write.Sync())
	must(t, write.Close())
	for _, portable := range []bool{false, true} {
		d := openTest(t, dir, Options{Portable: portable})
		l := d.levels[0]
		if runtime.GOOS == "linux" && (l.mapped == nil) != portable {
			t.Fatalf("portable=%t mapped=%t", portable, l.mapped != nil)
		}
		for id, name := range names {
			group, local := "example/a", id-8
			if id < 8 {
				group, local = "example", id
			}
			lookup(t, d, group, 15, name, uint32(local), true)
			reverse(t, d, group, 15, uint32(local), name)
		}
		data, close, err := l.data()
		must(t, err)
		_, off, err := l.blockKey(data, 0)
		must(t, err)
		_, end := l.blockBounds(0)
		size, err := data.read(off, 4)
		must(t, err)
		close()
		if end-off-4 >= int(binary.LittleEndian.Uint32(size)) {
			t.Fatal("fixture did not exercise a compressed block")
		}
		lookup(t, d, "example", 15, names[8], 0, false)
		must(t, d.Close())
	}
}

func TestAdmissionAndExclusiveOwner(t *testing.T) {
	dir := t.TempDir()
	d := openTest(t, dir, Options{BufferBytes: 240})
	if other, err := Open(dir, Options{}); err == nil {
		_ = other.Close()
		t.Fatal("second owner acquired dictionary")
	}
	if _, err := d.Assign("example", 2, strings.Repeat("a", 145)); err == nil {
		t.Fatal("admitted a key larger than the pending buffer")
	}
	if _, err := d.Assign("bad\x00group", 2, "sample"); err == nil {
		t.Fatal("admitted a group with an ambiguous separator")
	}
	if _, err := d.Assign("example", 2, strings.Repeat("a", maxKeyBytes)); err == nil {
		t.Fatal("admitted a key that cannot be stored")
	}
	for i := range 12 {
		assign(t, d, "example", 2, fmt.Sprintf("sample.%02d", i), uint32(i))
		if d.pending.used > 240 || len(d.pending.refs) > 2 {
			t.Fatalf("pending buffer exceeded its bound: %d bytes, %d names", d.pending.used, len(d.pending.refs))
		}
	}
	must(t, d.Sync())
	if len(d.levels) != 6 || d.pending.used != 0 {
		t.Fatalf("expected 6 sealed levels and empty pending buffer, got %d and %d", len(d.levels), d.pending.used)
	}
	must(t, d.Close())
	d = openTest(t, dir, Options{Portable: true, BufferBytes: 112})
	assign(t, d, "example", 2, "sample.01", 1)
	assign(t, d, "example", 2, "s.12", 12)
	must(t, d.Sync())
	reverse(t, d, "example", 2, 12, "s.12")
}

func TestConcurrentReadersAndLevelPublication(t *testing.T) {
	d := openTest(t, t.TempDir(), Options{BufferBytes: 256})
	assign(t, d, "example", 33, "sample.anchor", 0)
	must(t, d.Sync())
	start := make(chan struct{})
	var readers sync.WaitGroup
	for range 6 {
		readers.Go(func() {
			<-start
			for range 64 {
				id, ok, err := d.Lookup("example", 33, "sample.anchor")
				if err != nil || !ok || id != 0 {
					t.Errorf("concurrent name lookup: %d %t %v", id, ok, err)
					return
				}
				name, ok, err := d.LookupID("example", 33, 0)
				if err != nil || !ok || name != "sample.anchor" {
					t.Errorf("concurrent ID lookup: %q %t %v", name, ok, err)
					return
				}
			}
		})
	}
	close(start)
	defer readers.Wait()
	for i := range 16 {
		assign(t, d, "example", 33, fmt.Sprintf("sample.write.%02d", i), uint32(i+1))
	}
	must(t, d.Sync())
}

func TestCorruptLevelFailsClosed(t *testing.T) {
	for _, test := range []struct {
		name    string
		corrupt func([]byte) []byte
	}{
		{"truncated", func(b []byte) []byte { return b[:len(b)-8] }},
		{"bad checksum", func(b []byte) []byte { b[10] ^= 0x80; return b }},
		{"invalid block offset", func(b []byte) []byte {
			dataEnd := binary.LittleEndian.Uint32(b[len(b)-12:])
			binary.LittleEndian.PutUint32(b[dataEnd:], 1<<31)
			binary.LittleEndian.PutUint32(b[len(b)-4:], crc32.Checksum(b[:len(b)-4], checksum))
			return b
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			d := openTest(t, dir, Options{})
			assign(t, d, "example", 0, "sample.metric", 0)
			must(t, d.Sync())
			must(t, d.Close())
			file := filepath.Join(dir, levelName(1))
			raw, err := os.ReadFile(file)
			must(t, err)
			must(t, os.WriteFile(file, test.corrupt(bytes.Clone(raw)), 0600))
			for _, portable := range []bool{false, true} {
				d, err := Open(dir, Options{Portable: portable})
				if d != nil {
					_ = d.Close()
				}
				if !errors.Is(err, errCorrupt) {
					t.Fatalf("portable=%t: got %v, want corruption error", portable, err)
				}
			}
		})
	}
}

func TestOpenReadOnlyLeavesDictionaryUnchanged(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	id, err := d.Assign("example", 0, "fixture.metric")
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	lockPath := filepath.Join(dir, "LOCK")
	if err := os.Remove(lockPath); err != nil {
		t.Fatal(err)
	}
	reader, err := OpenReadOnly(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	name, found, err := reader.LookupID("example", 0, id)
	if err != nil || !found || name != "fixture.metric" {
		t.Fatalf("read-only dictionary lookup: %q, %t, %v", name, found, err)
	}
	if _, err := reader.Assign("example", 0, "fixture.other"); err == nil {
		t.Fatal("read-only dictionary admitted an assignment")
	}
	if err := reader.Sync(); err == nil {
		t.Fatal("read-only dictionary accepted a sync")
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(lockPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("read-only open created LOCK: %v", err)
	}
}
