package v2daemon

import (
	"fmt"
	"io"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2read"
)

func TestServingGraphiteCommitAndSeal(t *testing.T) {
	const now = int64(1_740_000_060)
	const name = "fixture.daemon"
	ctx := t.Context()
	root, _ := createArchive(t)
	owner, reader, err := OpenServing(ctx, root)
	require(t, err)
	t.Cleanup(func() { require(t, owner.Close()) })
	t.Cleanup(func() { require(t, reader.Close()) })
	intake, err := owner.Listen(ctx, "127.0.0.1:0", nil)
	require(t, err)

	read := func(fetch v2read.FetchFunc, want float64) {
		t.Helper()
		series, err := fetch(name, now-20, now-10, now)
		require(t, err)
		if series == nil || !slices.Equal(series.Values, []float64{want}) {
			t.Fatalf("occupied slot = %+v, want %v", series, want)
		}
	}
	latest := func(reader *v2read.Reader) v2read.FetchFunc {
		return func(name string, from, until, now int64) (*v2read.Series, error) {
			return reader.Fetch(ctx, name, from, until, now)
		}
	}
	write := func() {
		t.Helper()
		conn, err := net.DialTimeout("tcp", intake.Addr().String(), 3*time.Second)
		require(t, err)
		defer conn.Close()
		require(t, conn.SetDeadline(time.Now().Add(3*time.Second)))
		_, err = fmt.Fprintf(conn, "%s 7 %d\n%s 3 %d\n", name, now-10, name, now-20)
		require(t, err)
		require(t, conn.(*net.TCPConn).CloseWrite())
		_, err = io.Copy(io.Discard, conn)
		require(t, err)
	}
	require(t, reader.WithFetch(ctx, func(before v2read.FetchFunc) error {
		read(before, 1)
		write()
		read(before, 1) // The request retains its original publication.
		return nil
	}))
	read(latest(reader), 7)
	checkGap := func(reader *v2read.Reader) {
		t.Helper()
		series, err := reader.Fetch(ctx, name, now-30, now-20, now)
		require(t, err)
		if series == nil || !slices.Equal(series.Values, []float64{3}) {
			t.Fatalf("filled slot = %+v, want 3", series)
		}
	}
	checkGap(reader)
	require(t, reader.Close())
	require(t, owner.Close())

	// Recovery must reconstruct the same pending view without an intake socket.
	recovered, pending, err := OpenServing(ctx, root)
	require(t, err)
	t.Cleanup(func() { require(t, recovered.Close()) })
	t.Cleanup(func() { require(t, pending.Close()) })
	read(latest(pending), 7)
	checkGap(pending)
	require(t, pending.Close())
	require(t, recovered.Close())

	maint, err := v2core.OpenMaintenance(ctx, root)
	require(t, err)
	t.Cleanup(func() { require(t, maint.Close()) })
	got, err := maint.Maintain(ctx, v2core.MaintenanceOptions{MaxPartBytes: 8 << 20})
	require(t, err)
	if got.ScopesCompacted == 0 {
		t.Fatalf("no compaction result: %+v", got)
	}
	require(t, maint.Close())
	sealed, sealedReader, err := OpenServing(ctx, root)
	require(t, err)
	t.Cleanup(func() { require(t, sealed.Close()) })
	t.Cleanup(func() { require(t, sealedReader.Close()) })
	read(latest(sealedReader), 7)
	checkGap(sealedReader)
}
