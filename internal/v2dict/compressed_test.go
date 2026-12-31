package v2dict

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func writeLevel(path string, seq uint64, fill func(*levelWriter)) (*level, error) {
	return writeLevelKind(path, seq, seq, true, fill)
}

// Exercise unequal scope and block boundaries, misses between blocks, and seeks
// that advance into the next block. A separate L1 encoder is the merge oracle in
// TestCompactLevelDifferential.
func TestCompressedBlocks(t *testing.T) {
	for _, count := range []int{32, 128} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			var keys [][]byte
			for vs := uint16(0); vs < 3; vs++ {
				for i := 0; i < 257; i++ {
					key := scopeKey(nil, "group", vs)
					key = fmt.Appendf(key, "prefix.%05d.%s", i*2, bytes.Repeat([]byte("suffix."), 40))
					keys = append(keys, key)
				}
			}
			l, err := writeLevel(filepath.Join(t.TempDir(), "blocks.lvl"), 1, func(w *levelWriter) {
				w.blockN = count
				for i, k := range keys {
					w.add(k, (Entry{ID: uint32(i), Policy: uint16(i), Flags: uint8(i)}).put(nil))
				}
			})
			if err != nil {
				t.Fatal(err)
			}
			if l.blockN != count || l.nb != (len(keys)+count-1)/count {
				t.Fatal("block count not persisted")
			}
			for i, k := range keys {
				want := Entry{ID: uint32(i), Policy: uint16(i), Flags: uint8(i)}
				if got, ok := l.get(k); !ok || got != want {
					t.Fatalf("forward %d: %+v %v", i, got, ok)
				}
				gotKey, got := l.at(i, nil)
				if !bytes.Equal(gotKey, k) || got != want {
					t.Fatalf("reverse %d", i)
				}
				it := levelIter{l: l}
				if !it.seekGE(k, nil) || !bytes.Equal(it.key, k) || decode(it.val) != want {
					t.Fatalf("seek %d", i)
				}
				missing := bytes.Clone(k)
				missing[len(scopeKey(nil, "group", 0))+len("prefix.")+4]++
				if _, ok := l.get(missing); ok {
					t.Fatalf("missing key %d found", i)
				}
				if i%257 != 256 {
					it = levelIter{l: l}
					if !it.seekGE(missing, nil) || !bytes.Equal(it.key, keys[i+1]) {
						t.Fatalf("gap seek %d", i)
					}
				}
			}
			// Destroy a different block's frame. The mapped first-key index must still
			// allow a lookup of the final block without decoding the destroyed frame.
			f, err := os.OpenFile(l.path, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			offset := l.block(0) + 1
			_, k := binary.Uvarint(l.m[offset:])
			offset += k + len(l.first(0))
			_, k = binary.Uvarint(l.m[offset:])
			offset += k // compressed block follows the first key and raw length
			if _, err = f.WriteAt([]byte{0}, int64(offset)); err != nil {
				t.Fatal(err)
			}
			f.Close()
			if _, ok := l.get(keys[len(keys)-1]); !ok {
				t.Fatal("lookup decoded unrelated block")
			}
		})
	}
}

func TestCompactBlockSeparators(t *testing.T) {
	var keys [][]byte
	l, err := writeLevel(filepath.Join(t.TempDir(), "separators.lvl"), 1, func(w *levelWriter) {
		for i := range 2*w.blockN + 1 {
			key := fmt.Appendf(scopeKey(nil, "group", 13), "production.requests.%04d.long.metric.suffix", i)
			keys = append(keys, key)
			w.add(key, (Entry{ID: uint32(i)}).put(nil))
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	for block := range l.nb {
		pos := block * l.blockN
		key, separator := keys[pos], l.first(block)
		if !bytes.HasPrefix(key, separator) || len(separator) >= len(key) {
			t.Fatalf("block %d: separator %q is too long or unrelated to %q", block, separator, key)
		}
		if block == 0 {
			if len(separator) != 1 {
				t.Fatalf("first block: separator has %d bytes, want 1", len(separator))
			}
			continue
		}
		prev := keys[pos-1]
		shorter := separator[:len(separator)-1]
		if bytes.Compare(prev, separator) >= 0 || bytes.Compare(prev, shorter) < 0 {
			t.Fatalf("block %d: %q is not the shortest separator after %q", block, separator, prev)
		}
		it := levelIter{l: l}
		if !it.seekGE(separator, nil) || !bytes.Equal(it.key, key) {
			t.Fatalf("block %d: seek from separator did not find %q", block, key)
		}
	}
}

func TestCompressedIndexValidation(t *testing.T) {
	l, err := writeLevel(filepath.Join(t.TempDir(), "valid.lvl"), 1, func(w *levelWriter) {
		for i := 0; i < 100; i++ {
			w.add(append(scopeKey(nil, "g", 1), fmt.Appendf(nil, "n%03d", i)...), (Entry{ID: uint32(i)}).put(nil))
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, mutation := range []string{"zero block count", "oversize block count", "first offset", "last offset", "old codec"} {
		t.Run(mutation, func(t *testing.T) {
			data := bytes.Clone(l.m)
			switch mutation {
			case "zero block count":
				binary.LittleEndian.PutUint32(data, 0)
			case "oversize block count":
				binary.LittleEndian.PutUint32(data, 4097)
			case "first offset":
				binary.LittleEndian.PutUint64(data[l.dataLen:], 0)
			case "last offset":
				binary.LittleEndian.PutUint64(data[l.dataLen+8*(l.nb-1):], uint64(len(data)))
			case "old codec":
				binary.LittleEndian.PutUint32(data, 2<<16|uint32(l.blockN))
			}
			path := filepath.Join(t.TempDir(), "bad.lvl")
			if err := os.WriteFile(path, data, 0644); err != nil {
				t.Fatal(err)
			}
			if _, err := openLevel(path, 1, 1); !errors.Is(err, errCorrupt) {
				t.Fatalf("accepted %s: %v", mutation, err)
			}
		})
	}
}

// Compressed frame headers are validated only when read. Opening a level must
// not scan the compressed data pages just to validate otherwise cold names.
func TestCompressedHeaderValidatedOnAccess(t *testing.T) {
	l, err := writeLevel(filepath.Join(t.TempDir(), "header.lvl"), 1, func(w *levelWriter) { w.add(append(scopeKey(nil, "g", 1), "name"...), (Entry{ID: 1}).put(nil)) })
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Clone(l.m)
	data[l.block(0)] = 1
	path := filepath.Join(t.TempDir(), "bad-header.lvl")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}
	bad, err := openLevel(path, 1, 1)
	if err != nil {
		t.Fatalf("read cold data during open: %v", err)
	}
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("accepted corrupt accessed header")
		} else if e, ok := r.(error); !ok || !errors.Is(e, errCorrupt) {
			t.Fatalf("wrong panic: %v", r)
		}
	}()
	bad.at(0, nil)
}

func TestCompactMergeBlockSizeAfterReopen(t *testing.T) {
	const entries = 257
	const wantBlockEntries = 64
	dir := t.TempDir()
	for level := range 2 {
		seq := uint64(level + 1)
		_, err := writeLevel(levelPath(dir, seq, seq), seq, func(w *levelWriter) {
			w.blockN = 32 // existing L2 levels
			for i := level; i < entries; i += 2 {
				key := fmt.Appendf(scopeKey(nil, "group", 13), "metric.%04d", i)
				w.add(key, (Entry{ID: uint32(i)}).put(nil))
			}
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	check := func(want ...int) *Dict {
		t.Helper()
		d, err := Open(dir, Options{NoMerge: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = d.Close() })
		levels := d.snap.Load().levels
		if len(levels) != len(want) {
			t.Fatalf("reopened %d levels, want %d", len(levels), len(want))
		}
		for i, l := range levels {
			if !l.compact || l.blockN != want[i] {
				t.Fatalf("reopened level %d: compact=%t block entries=%d, want compact with %d entries", i, l.compact, l.blockN, want[i])
			}
		}
		var buf []byte
		for i := range entries {
			name := fmt.Appendf(nil, "metric.%04d", i)
			entry := Entry{ID: uint32(i)}
			if got, ok := d.Lookup("group", 13, name); !ok || got != entry {
				t.Fatalf("forward lookup %q returned %+v, %t", name, got, ok)
			}
			var got Entry
			var ok bool
			buf, got, ok = d.LookupID("group", 13, entry.ID, buf[:0])
			if !ok || got != entry || !bytes.Equal(buf, name) {
				t.Fatalf("reverse lookup %d returned %q, %+v, %t", i, buf, got, ok)
			}
		}
		return d
	}

	d := check(32, 32)
	if err := d.MergeAll(); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	check(wantBlockEntries)
}
