package carbon

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/carbonserver"
	"github.com/go-graphite/go-carbon/persister"
	"github.com/go-graphite/go-carbon/receiver/tcp"
	"github.com/lomik/zapwriter"
	"golang.org/x/sys/unix"
)

func TestIndexWarmupOverlapsRestoreWithoutOpeningReceivers(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	defer zapwriter.Test()()
	root := t.TempDir()
	app := New(testConfig(t, root))
	if err := app.ParseConfig(); err != nil {
		t.Fatal(err)
	}
	cfg := app.Config
	cfg.Whisper.Compressed = true
	cfg.Whisper.Quotas = persister.WhisperQuotas{{Pattern: "/", Metrics: 1}}
	cfg.Dump.Enabled = true
	cfg.Dump.Path = root
	cfg.Dump.RestorePerSecond = 0
	cfg.Udp.Enabled = false
	cfg.Pickle.Enabled = false
	cfg.Grpc.Enabled = false
	cfg.Carbonlink.Enabled = false
	cfg.Tcp.Enabled = true
	cfg.Tcp.Listen = "127.0.0.1:0"
	cfg.Carbonserver.Enabled = true
	cfg.Carbonserver.Listen = "127.0.0.1:0"
	cfg.Carbonserver.TrieIndex = true
	cfg.Carbonserver.ConcurrentIndex = true
	cfg.Carbonserver.RealtimeIndex = 10
	cfg.Carbonserver.FileListCache = filepath.Join(t.TempDir(), "flc")
	flc, err := carbonserver.NewFileListCache(cfg.Carbonserver.FileListCache, carbonserver.FLCVersion2, 'w')
	if err != nil {
		t.Fatal(err)
	}
	if err := flc.Write(&carbonserver.FLCEntry{Path: "/existing/metric.wsp", LogicalSize: 1024, PhysicalSize: 1024, DataPoints: 60}); err != nil {
		t.Fatal(err)
	}
	if err := flc.Close(); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	dump := makeBlockingInputDump(t, root)
	done := make(chan error, 1)
	go func() { done <- app.Start() }()
	writer := openBlockingInputDump(t, dump, done)
	defer writer.Close()
	// Logs are synchronized by zapwriter.Test; do not read App fields while Start
	// holds its mutex. Wait for index publication while restore waits for input.
	deadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(zapwriter.TestString(), "file list updated") {
		select {
		case err := <-done:
			t.Fatalf("Start returned before index warmup during replay: %v\n%s", err, zapwriter.TestString())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("index did not warm during restore")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case err := <-done:
		t.Fatalf("startup returned while the dump was open: %v", err)
	default:
	}
	if strings.Contains(zapwriter.TestString(), " restore finished ") {
		t.Fatal("index warmup waited for dump loading to finish")
	}
	if strings.Contains(zapwriter.TestString(), "starting carbonserver") {
		t.Fatal("carbonserver started before restore drained")
	}
	restoreReleased := time.Now()
	finishBlockingInputDump(t, writer, fmt.Sprintf("restore.one 1 %d\nrestore.two 2 %d\n", now, now))
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("startup stalled")
	}
	defer app.Stop()
	if app.restart.inputOpened.Before(restoreReleased) || app.restart.readsServing.Before(restoreReleased) {
		t.Fatalf("listeners opened before restore drained: input %s, reads %s", app.restart.inputOpened, app.restart.readsServing)
	}
	for _, addr := range []net.Addr{app.Receivers[0].Receiver.(*tcp.TCP).Addr(), app.Carbonserver.HTTPListener().Addr()} {
		conn, err := net.DialTimeout("tcp", addr.String(), time.Second)
		if err != nil {
			t.Fatalf("listener %s did not open after restore: %v", addr, err)
		}
		conn.Close()
	}
	for _, name := range []string{"one", "two"} {
		if _, err := os.Stat(filepath.Join(root, "restore", name+".wsp")); err != nil {
			t.Fatalf("live quota rejected restored file %s: %v", name, err)
		}
	}
	if !app.Cache.IsEmpty() {
		t.Fatal("receivers started before restore drained")
	}
	logs := zapwriter.TestString()
	indexReady := strings.Index(logs, "file list updated")
	restoreDone := strings.Index(logs, " restore finished ")
	receiversStarting := strings.Index(logs, "dump restored, starting receivers")
	if indexReady < 0 || restoreDone < indexReady || receiversStarting < restoreDone {
		t.Fatal("expected index warmup, restore, then listeners", logs)
	}
	deadline = time.Now().Add(5 * time.Second)
	for !app.Carbonserver.MetricExists("restore.two") {
		if time.Now().After(deadline) {
			t.Fatal("post-restore scan missed restored metric")
		}
		time.Sleep(time.Millisecond)
	}
}

func makeBlockingInputDump(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "input.1.1")
	if err := unix.Mkfifo(path, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func openBlockingInputDump(t *testing.T, path string, started <-chan error) *os.File {
	t.Helper()
	// A nonblocking writer opens only after the actual restore reader has
	// opened the FIFO. Keep the writer open until the test releases restore.
	deadline := time.Now().Add(5 * time.Second)
	for {
		writer, err := os.OpenFile(path, os.O_WRONLY|unix.O_NONBLOCK, 0)
		if err == nil {
			return writer
		}
		select {
		case startErr := <-started:
			t.Fatalf("startup returned before opening the dump: %v", startErr)
		default:
		}
		if !errors.Is(err, unix.ENXIO) || time.Now().After(deadline) {
			t.Fatalf("waiting for dump reader: %v", err)
		}
		time.Sleep(time.Millisecond)
	}
}

func finishBlockingInputDump(t *testing.T, writer *os.File, input string) {
	t.Helper()
	if _, err := io.WriteString(writer, input); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
}
