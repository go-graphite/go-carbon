package carbonserver

import (
	"bytes"
	"encoding/hex"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net"
	"runtime"
	"runtime/metrics"
	"testing"
	"time"

	"github.com/blevesearch/vellum"
	"golang.org/x/net/http2"
)

func perfMethod(t *testing.T, path, name string) *ast.FuncDecl {
	t.Helper()
	set := token.NewFileSet()
	file, err := parser.ParseFile(set, path, nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	for _, declaration := range file.Decls {
		if method, ok := declaration.(*ast.FuncDecl); ok && method.Name.Name == name {
			return method
		}
	}
	t.Fatalf("%s: method %s not found", path, name)
	return nil
}

// spec: Opening a mapped index validates its 2 required files concurrently, plus the directory file when present.
func TestPerfMappedFileValidation(t *testing.T) {
	parallel := 0
	ast.Inspect(perfMethod(t, "snapshot_fst.go", "openIndexSnapshot").Body, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok || len(call.Args) != 1 {
			return true
		}
		selector, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || selector.Sel.Name != "Go" {
			return true
		}
		ast.Inspect(call.Args[0], func(node ast.Node) bool {
			if ident, ok := node.(*ast.Ident); ok && ident.Name == "mapSnapshotFile" {
				parallel++
			}
			return true
		})
		return false
	})
	if parallel != 3 {
		t.Fatalf("mapped file validators launched in parallel=%d, want 3", parallel)
	}
}

// spec: A gRPC client can send the first 4 MiB of DATA on a fresh stream without waiting for the server to replenish flow-control credit.
func TestPerfGRPCWindows(t *testing.T) {
	listener := NewCarbonserverListener(nil)
	if err := listener.ListenGRPC("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Stop() })
	dialer := net.Dialer{Timeout: 5 * time.Second}
	conn, err := dialer.DialContext(t.Context(), "tcp", listener.grpcListener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.WriteString(conn, http2.ClientPreface); err != nil {
		t.Fatal(err)
	}
	framer := http2.NewFramer(conn, conn)
	if err := framer.WriteSettings(); err != nil {
		t.Fatal(err)
	}
	if err := framer.WritePing(false, [8]byte{}); err != nil {
		t.Fatal(err)
	}
	var stream, connection uint32 = 65535, 65535
	for acknowledged := false; !acknowledged; {
		frame, err := framer.ReadFrame()
		if err != nil {
			t.Fatal(err)
		}
		switch frame := frame.(type) {
		case *http2.SettingsFrame:
			if initial, ok := frame.Value(http2.SettingInitialWindowSize); ok {
				stream = initial
			}
		case *http2.WindowUpdateFrame:
			if frame.StreamID == 0 {
				connection += frame.Increment
			}
		case *http2.PingFrame:
			acknowledged = frame.Flags.Has(http2.FlagPingAck)
		}
	}
	if credit := min(stream, connection); credit < 4<<20 {
		t.Fatalf("initial gRPC DATA credit = %d bytes (stream=%d, connection=%d), want at least 4 MiB", credit, stream, connection)
	}
}

// spec: Listing a million mapped metrics runs in parallel with at most 4 listing workers and never more workers than execution threads.
func TestPerfParallelMetricListing(t *testing.T) {
	const rows, prefix = 1_000_000, "\x00metric\x00"
	var data bytes.Buffer
	builder, err := vellum.New(&data, nil)
	if err != nil {
		t.Fatal(err)
	}
	rowKey := []byte(prefix + "000000.wsp")
	for row := range rows {
		digits := [3]byte{byte(row >> 16), byte(row >> 8), byte(row)}
		hex.Encode(rowKey[len(prefix):], digits[:])
		if err := builder.Insert(rowKey, uint64(row)); err != nil {
			t.Fatal(err)
		}
	}
	if err := builder.Close(); err != nil {
		t.Fatal(err)
	}
	index, err := vellum.Load(data.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = index.Close() })
	snapshot := &indexSnapshot{index: index}
	destination := make([]string, 0, rows)
	previous := runtime.GOMAXPROCS(0)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	samples := []metrics.Sample{{Name: "/sched/goroutines-created:goroutines"}}
	for _, threads := range []int{2, 8} {
		runtime.GOMAXPROCS(threads)
		runtime.GC()
		metrics.Read(samples)
		before := samples[0].Value.Uint64()
		listed := snapshot.appendMetricNames(destination, '.')
		metrics.Read(samples)
		if workers, limit := samples[0].Value.Uint64()-before, uint64(min(threads, 4)); workers < 2 || workers > limit {
			t.Errorf("%d execution threads: listing started %d workers, want 2–%d", threads, workers, limit)
		}
		if len(listed) != rows || listed[0] != "metric.000000" || listed[rows-1] != "metric.0f423f" {
			t.Fatalf("listing returned %d rows or returned names out of order", len(listed))
		}
	}
}

// The select shape determines whether the compiler calls the multi-channel select runtime.
// spec: Checking scan cancellation uses 2 separate nonblocking single-channel polls.
func TestPerfScanCancellationSelects(t *testing.T) {
	polls := 0
	ast.Inspect(perfMethod(t, "scan_parallel.go", "stopped").Body, func(node ast.Node) bool {
		selection, ok := node.(*ast.SelectStmt)
		if !ok {
			return true
		}
		var receives, defaults int
		for _, statement := range selection.Body.List {
			if statement.(*ast.CommClause).Comm == nil {
				defaults++
			} else {
				receives++
			}
		}
		if receives != 1 || defaults != 1 {
			t.Errorf("cancellation poll has %d channel cases and %d defaults, want 1 each", receives, defaults)
		}
		polls++
		return true
	})
	if polls != 2 {
		t.Fatalf("found %d select polls, want 2", polls)
	}
}
