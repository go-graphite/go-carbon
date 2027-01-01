package carbon

import (
	"go/ast"
	"go/token"
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/carbonserver"
)

func perfSelector(expression ast.Expr, receiver, name string) bool {
	selector, ok := expression.(*ast.SelectorExpr)
	return ok && selector.Sel.Name == name && astIdent(selector.X, receiver)
}

func astIdent(expression ast.Expr, name string) bool {
	ident, ok := expression.(*ast.Ident)
	return ok && ident.Name == name
}

// Reloading canonical render keys makes 2 equivalent target orders share 1 cache entry without restarting the listener.
func TestPerfCanonicalReload(t *testing.T) {
	forwarded := 0
	ast.Inspect(perfFunction(t, "app.go", "configure").Body, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok || len(call.Args) != 1 || !perfSelector(call.Args[0], "after", "QueryCacheCanonicalKeys") {
			return true
		}
		if setter, ok := call.Fun.(*ast.SelectorExpr); ok && setter.Sel.Name == "SetQueryCacheCanonicalKeys" && perfSelector(setter.X, "app", "Carbonserver") {
			forwarded++
		}
		return true
	})
	if forwarded != 1 {
		t.Fatalf("config reload forwarded the canonical key policy %d times, want 1", forwarded)
	}
}

// The default saved file list format is version 1; opting into version 2 retains per-file sizes and timestamps.
func TestPerfCatalogueVersion(t *testing.T) {
	if got := NewConfig().Carbonserver.FileListCacheVersion; got != 1 {
		t.Fatalf("default file list version=%d, want 1", got)
	}
	path := filepath.Join(t.TempDir(), "catalogue")
	entry := carbonserver.FLCEntry{Path: "/namespace/metric.wsp", LogicalSize: 4096, PhysicalSize: 8192, DataPoints: 120, FirstSeenAt: 123}
	writer, err := carbonserver.NewFileListCache(path, carbonserver.FLCVersion2, 'w')
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Write(&entry); err != nil {
		_ = writer.Abort()
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	reader, err := carbonserver.NewFileListCache(path, carbonserver.FLCVersionUnspecified, 'r')
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	got, err := reader.Read()
	if err != nil || *got != entry {
		t.Fatalf("v2 catalogue entry=%+v, want %+v, err=%v", got, entry, err)
	}
}

// The default glob and render limits are 10,000,000 and 1,000,000 metrics, respectively.
func TestPerfQueryGuardrails(t *testing.T) {
	config := NewConfig().Carbonserver
	if config.MaxMetricsGlobbed != 10_000_000 || config.MaxMetricsRendered != 1_000_000 {
		t.Fatalf("default metrics globbed/rendered=%d/%d, want 10000000/1000000", config.MaxMetricsGlobbed, config.MaxMetricsRendered)
	}
}

// By default, a periodic index refresh collects newly cached names from 0 write-cache shards.
func TestPerfDefaultCacheScan(t *testing.T) {
	if NewConfig().Carbonserver.CacheScan {
		t.Fatal("cache-only metric collection is enabled by default")
	}
}

// Cache dump shutdown launches 1 background sync before preparing the pending-read index and joins it before stopping input.
func TestPerfDumpSyncOverlap(t *testing.T) {
	var start, joined, inputStop token.Pos
	var prepares []token.Pos
	launches := 0
	body := perfFunction(t, "grace.go", "DumpStop").Body
	ast.Inspect(body, func(node ast.Node) bool {
		switch statement := node.(type) {
		case *ast.GoStmt:
			ast.Inspect(statement.Call, func(node ast.Node) bool {
				send, ok := node.(*ast.SendStmt)
				if ok && astIdent(send.Chan, "cacheSynced") {
					if call, ok := send.Value.(*ast.CallExpr); ok && perfSelector(call.Fun, "dump", "Sync") {
						start, launches = statement.Pos(), launches+1
					}
				}
				return true
			})
		case *ast.CallExpr:
			if perfSelector(statement.Fun, "builder", "Prepare") {
				prepares = append(prepares, statement.Pos())
			}
			if joined != token.NoPos && perfSelector(statement.Fun, "app", "stopInputListeners") {
				inputStop = statement.Pos()
			}
		case *ast.UnaryExpr:
			if statement.Op == token.ARROW && astIdent(statement.X, "cacheSynced") {
				joined = statement.Pos()
			}
		}
		return true
	})
	overlaps := false
	for _, prepare := range prepares {
		overlaps = overlaps || start < prepare && prepare < joined
	}
	if launches != 1 || !overlaps || joined >= inputStop {
		t.Fatalf("dump sync launch=%d, index prepares=%v, sync join=%d, input stop=%d, launches=%d", start, prepares, joined, inputStop, launches)
	}
}
