package carbon

import (
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/helper/malloc"
)

// A v2 store starts the configured periodic malloc_trim, as the classic
// startup path does, and stops it with the app.
func TestV2StartsMallocTrim(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	app := v2TestApp(t, t.TempDir())
	app.Config.Common.MallocTrimInterval = &Duration{time.Hour}
	if err := app.Start(); err != nil {
		app.Stop()
		t.Fatal(err)
	}
	if got, want := app.mallocTrimmer != nil, malloc.Supported(); got != want {
		app.Stop()
		t.Fatalf("v2 malloc trimmer running = %v, want %v", got, want)
	}
	if malloc.Supported() && app.mallocTrimEvery != time.Hour {
		app.Stop()
		t.Fatalf("v2 malloc trim interval = %v, want 1h", app.mallocTrimEvery)
	}
	app.Stop()
	if app.mallocTrimmer != nil {
		t.Fatal("malloc trimmer still running after Stop")
	}
}
