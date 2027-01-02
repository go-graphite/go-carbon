package chunkstore

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

func perfProductionFunction(t *testing.T, file, name string) *ast.FuncDecl {
	t.Helper()
	source, err := parser.ParseFile(token.NewFileSet(), file, nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	for _, declaration := range source.Decls {
		if function, ok := declaration.(*ast.FuncDecl); ok && function.Name.Name == name {
			return function
		}
	}
	t.Fatalf("no declaration for %s in %s", name, file)
	return nil
}

func perfCalls(node ast.Node, method string) int {
	count := 0
	ast.Inspect(node, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok {
			if selector, ok := call.Fun.(*ast.SelectorExpr); ok && selector.Sel.Name == method {
				count++
			}
		}
		return true
	})
	return count
}

// The sorted slice exposes no comparison counter; check the seek at the loop boundary.
// spec: Visiting sorted native record keys uses 1 binary seek before scanning matching keys.
func TestPerfNativeRecordPrefixSeek(t *testing.T) {
	finder := perfProductionFunction(t, "transfer_record.go", "Visit")
	seeks := 0
	for _, statement := range finder.Body.List {
		if loop, ok := statement.(*ast.RangeStmt); ok {
			if window, ok := loop.X.(*ast.SliceExpr); !ok || window.Low == nil || seeks != 1 {
				t.Fatalf("record scan did not start after exactly one seek (got %d)", seeks)
			}
			return
		}
		seeks += perfCalls(statement, "BinarySearchFunc")
	}
	t.Fatal("no matching-prefix scan")
}

// Check the unwind order directly; the read view has no close notification.
// spec: Expiration releases its writer stripes before the 1 deferred validation view cleanup.
func TestPerfExpirationUnlocksBeforeViewCleanup(t *testing.T) {
	remove := perfProductionFunction(t, "expiration.go", "deleteBatchIfUnchanged")
	viewClose, unlock := 0, 0
	for index, statement := range remove.Body.List {
		if deferCall, ok := statement.(*ast.DeferStmt); ok {
			if perfCalls(deferCall, "close") == 1 && perfCalls(deferCall, "Close") == 1 {
				viewClose = index
			}
			if perfCalls(deferCall, "Unlock") == 1 {
				unlock = index
			}
		}
	}
	if viewClose == 0 || unlock <= viewClose {
		t.Fatalf("validation view cleanup defer = %d; stripe release defer = %d", viewClose, unlock)
	}
}
