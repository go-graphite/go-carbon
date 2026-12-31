package prompart

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

var (
	frameFixtureRoot string
	frameSourceOnce  sync.Once
	frameSourcePath  string
	frameInventories = map[int]*frameInventoryFixture{
		1: {},
		3: {},
	}
)

type frameInventoryFixture struct {
	once sync.Once
	path string
}

func TestMain(m *testing.M) {
	code := m.Run()
	if frameFixtureRoot != "" {
		if err := os.RemoveAll(frameFixtureRoot); err != nil {
			fmt.Fprintln(os.Stderr, err)
			code = 1
		}
	}
	os.Exit(code)
}

func frameSpanningSource(t *testing.T) string {
	t.Helper()
	frameSourceOnce.Do(func() {
		root, err := os.MkdirTemp("", "prompart-frames-")
		if err != nil {
			t.Fatal(err)
		}
		frameFixtureRoot = root
		frameSourcePath = buildFrameSpanningSource(t, root)
	})
	if frameSourcePath == "" {
		t.Fatal("frame-spanning source fixture failed to initialize")
	}
	return frameSourcePath
}

// Share sealed inputs only. Each caller still opens its own readers, runs its
// own HTTP fixture and uses a private cache when it tests eviction or repair.
func frameSpanningInventory(t *testing.T, batch int) string {
	t.Helper()
	source := frameSpanningSource(t)
	fixture := frameInventories[batch]
	fixture.once.Do(func() {
		report, err := ImportBatch(t.Context(), BatchImportOptions{
			Source: source, Root: filepath.Join(frameFixtureRoot, fmt.Sprint(batch)),
			Tenant: testTenant, BatchSeries: batch, PartBytes: DefaultPartBytes,
		})
		if err != nil {
			t.Fatal(err)
		}
		fixture.path = report.Inventory
	})
	if fixture.path == "" {
		t.Fatal("frame-spanning inventory fixture failed to initialize")
	}
	return fixture.path
}
