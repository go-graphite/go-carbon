package prompart

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"unsafe"

	"golang.org/x/sys/unix"
)

func TestMappedIndexColdRowReads(t *testing.T) {
	page := os.Getpagesize()
	path := filepath.Join(t.TempDir(), "rows")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	data := make([]byte, 12*page)
	for i := range data {
		data[i] = byte(i/page + 1)
	}
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := unix.Fadvise(int(f.Fd()), 0, 0, unix.FADV_DONTNEED); err != nil {
		t.Fatal(err)
	}
	mapping, err := unix.Mmap(int(f.Fd()), 0, len(data), unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Munmap(mapping)
	rows := []rowRange{{0, uint32((len(data) - indexImageHeader - imageDirectorySize) / imageRunSize)}}
	r := newIndexRowReader(f, mapping, 4*page)
	residency := func() [12]byte {
		t.Helper()
		var flags [12]byte
		_, _, errno := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(unsafe.SliceData(mapping))),
			uintptr(len(mapping)), uintptr(unsafe.Pointer(&flags[0])))
		runtime.KeepAlive(mapping)
		runtime.KeepAlive(&flags)
		if errno != 0 {
			t.Fatal(errno)
		}
		return flags
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got := r.read(ctx, rows, nil); got != 0 {
		t.Fatalf("canceled hint read %d bytes", got)
	}
	flags := residency()
	if flags[1]&1 != 0 || flags[2]&1 != 0 || flags[3]&1 != 0 || flags[4]&1 != 0 {
		t.Skip("filesystem does not evict these pages with POSIX_FADV_DONTNEED")
	}
	if got := r.read(t.Context(), rows, nil); got != 4*page {
		t.Fatalf("cold hint read %d bytes, want %d", got, 4*page)
	}
	flags = residency()
	for i := 1; i < 5; i++ {
		if flags[i]&1 == 0 {
			t.Fatalf("selected page %d remains cold", i)
		}
	}
	if got := r.read(t.Context(), rows, nil); got != 0 {
		t.Fatalf("warm hint read %d bytes", got)
	}
}
