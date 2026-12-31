package carbon

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/cache"
	"github.com/go-graphite/go-carbon/carbonserver"
)

// shutdownTestCleanupNotice replaces DumpStop's five-second input cleanup
// notice in these tests.
const shutdownTestCleanupNotice = 50 * time.Millisecond

// Exercise the App lifecycle: testing CarbonserverListener.Stop alone misses
// the SIGUSR2 path which exits the process as soon as DumpStop returns.
func testShutdownWaitsForActiveRead(t *testing.T) {
	for _, tc := range []struct {
		name      string
		dump      bool
		hold      time.Duration
		slowInput bool
	}{
		{name: "Stop", hold: 100 * time.Millisecond},
		// DumpStop waits shutdownTestCleanupNotice for input cleanup before it
		// logs and keeps waiting (five seconds in production). Active reads
		// must get the read server's own grace period beyond that notice.
		{name: "DumpStop", dump: true, hold: 3 * shutdownTestCleanupNotice},
		{name: "DumpStopSlowInput", dump: true, hold: 3 * shutdownTestCleanupNotice, slowInput: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			app, started, unblock, readDone := startBlockedShutdownRead(t)
			select {
			case <-started:
			case err := <-readDone:
				t.Fatalf("read returned before reaching the handler: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("read did not start")
			}
			// Shutdown polls the state of a real TCP connection, so the test runs on
			// the real clock with a short cleanup notice: under synctest the shutdown
			// deadline could pass before the peer goroutine ran and leave cleanup blocked.
			defer unblock()
			var inputStarted chan struct{}
			release := func() {}
			if tc.slowInput {
				inputStarted = make(chan struct{})
				releaseInput := make(chan struct{})
				app.FlushTraces = func() { close(inputStarted); <-releaseInput }
				release = sync.OnceFunc(func() { close(releaseInput) })
			}
			defer release()
			stopped := make(chan error, 1)
			go func() {
				if tc.dump {
					stopped <- app.DumpStop()
				} else {
					app.Stop()
					stopped <- nil
				}
			}()
			if inputStarted != nil {
				select {
				case <-inputStarted:
				case err := <-stopped:
					t.Fatalf("shutdown returned before blocked input cleanup: %v", err)
				}
			}
			select {
			case err := <-stopped:
				t.Fatalf("shutdown returned with an active read: %v", err)
			case <-time.After(tc.hold):
			}
			select {
			case err := <-readDone:
				t.Fatalf("read returned before release: %v", err)
			default:
			}
			release()
			unblock()
			if err := <-readDone; err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-stopped:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("shutdown did not finish after the read")
			}
		})
	}
}

// TestDumpStopServesReadsDuringInputCleanup checks new reads during blocked cleanup.
func TestDumpStopServesReadsDuringInputCleanup(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	app, started, unblock, readDone := startBlockedShutdownRead(t)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("read did not start")
	}
	inputStarted, releaseInput := make(chan struct{}), make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(releaseInput) }) }
	t.Cleanup(release)
	app.FlushTraces = func() { close(inputStarted); <-releaseInput }
	stopped := make(chan error, 1)
	go func() { stopped <- app.DumpStop() }()
	select {
	case <-inputStarted:
	case err := <-stopped:
		t.Fatalf("shutdown returned before blocked input cleanup: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("input cleanup did not start")
	}
	// A new read must still be accepted while unrelated input cleanup runs.
	if err := readShutdownResponse("http://" + app.Config.Carbonserver.Listen + "/admin/info?scopes=quick"); err != nil {
		t.Error(err)
	}
	release()
	unblock()
	if err := <-readDone; err != nil {
		t.Error(err)
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not finish after the read")
	}
}

func startBlockedShutdownRead(t *testing.T) (*App, <-chan struct{}, func(), <-chan error) {
	t.Helper()
	app := New("")
	app.inputCleanupNotice = shutdownTestCleanupNotice
	app.Config = NewConfig()
	app.Config.Dump.Enabled = true
	app.Config.Dump.Path = t.TempDir()
	app.Cache = cache.New()
	cs := carbonserver.NewCarbonserverListener(app.Cache.Get)
	app.Carbonserver = cs
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(func() { unblock(); cs.Stop() })
	cs.RegisterInternalInfoHandler("blocked", func() map[string]interface{} {
		close(started)
		<-release
		return map[string]interface{}{"complete": true}
	})
	cs.RegisterInternalInfoHandler("quick", func() map[string]interface{} {
		return map[string]interface{}{"complete": true}
	})
	// Bind an ephemeral port directly: reserving one and closing it first lets a
	// parallel test take the port before Listen binds it.
	if err := cs.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	addr := cs.HTTPListener().Addr().String()
	app.Config.Carbonserver.Listen = addr
	readDone := make(chan error, 1)
	go func() { readDone <- readShutdownResponse("http://" + addr + "/admin/info?scopes=blocked") }()
	return app, started, unblock, readDone
}

func readShutdownResponse(url string) error {
	client := &http.Client{Timeout: 15 * time.Second}
	res, err := client.Get(url)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	if res.StatusCode != http.StatusOK || !strings.Contains(string(body), `"complete":true`) {
		return fmt.Errorf("read interrupted: status=%d body=%s", res.StatusCode, body)
	}
	return nil
}
