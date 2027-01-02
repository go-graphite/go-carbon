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

// spec: Reloading canonical render keys makes 2 equivalent target orders share 1 cache entry without restarting the listener.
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

// spec: The default saved catalog stays readable by a path-only reader, and opting into metadata lets the reader recover sizes and timestamps without accessing the metric files.
func TestPerfCatalogueVersion(t *testing.T) {
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		checkPerfCatalogueRoundTrip(t, carbonserver.FLCVersion(cfg.Carbonserver.FileListCacheVersion), carbonserver.FLCVersion1, false)
	})
	checkPerfCatalogueRoundTrip(t, carbonserver.FLCVersion2, carbonserver.FLCVersionUnspecified, true)
}

func checkPerfCatalogueRoundTrip(t *testing.T, write, read carbonserver.FLCVersion, metadata bool) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "catalogue")
	entry := carbonserver.FLCEntry{Path: "/namespace/metric.wsp", LogicalSize: 4096, PhysicalSize: 8192, DataPoints: 120, FirstSeenAt: 123}
	writer, err := carbonserver.NewFileListCache(path, write, 'w')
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
	reader, err := carbonserver.NewFileListCache(path, read, 'r')
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	got, err := reader.Read()
	if err != nil || got.Path != entry.Path || metadata && *got != entry {
		t.Fatalf("catalogue metadata=%t: got %+v, want %+v (read=%v)", metadata, got, entry, err)
	}
}

// spec: Carbonserver budgets at most 10 million trie matches per glob and at most 1 million rendered metrics per target, with the render allowance no larger than the glob allowance.
func TestPerfQueryGuardrails(t *testing.T) {
	withPerfConfigs(t, func(t *testing.T, cfg *Config) {
		globbed, rendered := cfg.Carbonserver.MaxMetricsGlobbed, cfg.Carbonserver.MaxMetricsRendered
		if globbed <= 0 || globbed > 10_000_000 || rendered <= 0 || rendered > min(globbed, 1_000_000) {
			t.Fatalf("query fanout budget: %d glob matches and %d rendered metrics", globbed, rendered)
		}
	})
}

// spec: By default, a periodic index refresh collects newly cached names from 0 write-cache shards.
func TestPerfDefaultCacheScan(t *testing.T) {
	if NewConfig().Carbonserver.CacheScan {
		t.Fatal("cache-only metric collection is enabled by default")
	}
}

// spec: Cache dump shutdown launches 1 background sync before preparing the pending-read index and joins it before stopping input.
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
