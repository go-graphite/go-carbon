package prompart

import (
	"context"
	"os"
	"runtime"
	"unsafe"

	"golang.org/x/sys/unix"
)

const maxRowReadPages = 32

type indexRowReader struct {
	file *os.File
	data []byte
	size int
}

func newIndexRowReader(file *os.File, data []byte, budget int) *indexRowReader {
	if budget < 2*os.Getpagesize() {
		return nil
	}
	return &indexRowReader{file: file, data: data, size: budget}
}

// Read adjacent cold pages of selected run records in one
// positional read. The mapping remains authoritative. Never inspect more
// than the configured byte budget, even when all inspected pages are warm.
func (r *indexRowReader) read(ctx context.Context, ranges []rowRange, packed *imagePackedRuns) int {
	page := os.Getpagesize()
	remaining := r.size / page
	var scratch []byte
	var readBytes int
	for _, span := range ranges[:min(len(ranges), remaining)] {
		if remaining < 2 || ctx.Err() != nil {
			break
		}
		const runBase = int64(indexImageHeader + imageDirectorySize)
		// Limit the hint to complete pages inside the span. Separate spans
		// cannot overlap, so a warm page is inspected at most once.
		start, end := int64(span.start)*imageRunSize, int64(span.end)*imageRunSize
		if packed != nil && packed.count != 0 {
			start, end = packed.recordStart(int(span.start)), packed.recordStart(int(span.end))
		}
		start = (runBase + start + int64(page) - 1) / int64(page) * int64(page)
		end = (runBase + end) / int64(page) * int64(page)
		for end-start >= int64(2*page) && remaining >= 2 && ctx.Err() == nil {
			count := min(int((end-start)/int64(page)), remaining, maxRowReadPages)
			data := r.data[start : start+int64(count*page)]
			var pages [maxRowReadPages]byte
			_, _, errno := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(unsafe.SliceData(data))),
				uintptr(len(data)), uintptr(unsafe.Pointer(&pages[0])))
			runtime.KeepAlive(data)
			runtime.KeepAlive(&pages)
			if errno != 0 {
				return readBytes
			}
			for i := 0; i < count; {
				if pages[i]&1 != 0 {
					i++
					continue
				}
				j := i + 1
				for j < count && pages[j]&1 == 0 {
					j++
				}
				if j-i >= 2 && ctx.Err() == nil {
					size := (j - i) * page
					if cap(scratch) < size {
						scratch = make([]byte, size)
					}
					n, _ := r.file.ReadAt(scratch[:size], start+int64(i*page))
					readBytes += n
				}
				i = j
			}
			start += int64(count * page)
			remaining -= count
		}
	}
	return readBytes
}
