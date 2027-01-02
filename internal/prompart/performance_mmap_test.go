//go:build linux || darwin

package prompart

import (
	"os"
	"runtime/debug"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// spec: A single-chunk Prometheus packed index row reads 0 literal or duplicate metadata words when it uses run bounds.
func TestPerfPackedChunkRunLookup(t *testing.T) {
	page := os.Getpagesize()
	mapped, err := unix.Mmap(-1, 0, 2*page, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, unix.Munmap(mapped)) })
	group := mapped[page-16 : page-16+imageChunkGroupSize]
	imageOrder.PutUint32(group[16:], 1)
	require.NoError(t, unix.Mprotect(mapped[:page], unix.PROT_NONE))
	previous := debug.SetPanicOnFault(true)
	defer debug.SetPanicOnFault(previous)
	defer func() {
		if recover() != nil {
			t.Fatal("run-bounds lookup faulted the unused literal and duplicate metadata page")
		}
	}()
	record, usesRun, dense := (&imagePackedChunks{groups: group}).record(0)
	require.Nil(t, record)
	require.True(t, usesRun)
	require.False(t, dense)
}
