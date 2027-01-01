package carbonserver

import (
	"bytes"
	"go/ast"
	"go/constant"
	"go/format"
	"go/parser"
	"go/token"
	"go/types"
	"testing"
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

// Opening a mapped index validates its 2 required files concurrently, plus the directory file when present.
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

func perfConstant(expression ast.Expr) int64 {
	var source bytes.Buffer
	if err := format.Node(&source, token.NewFileSet(), expression); err != nil {
		return -1
	}
	value, err := types.Eval(token.NewFileSet(), nil, token.NoPos, source.String())
	if err != nil || value.Value == nil {
		return -1
	}
	result, ok := constant.Int64Val(value.Value)
	if !ok {
		return -1
	}
	return result
}

// The gRPC stream and connection initial flow-control windows are both 4 MiB.
//
// Check server option expressions without starting a listener or negotiating a connection.
func TestPerfGRPCWindows(t *testing.T) {
	options := map[string]int64{"InitialWindowSize": 0, "InitialConnWindowSize": 0}
	ast.Inspect(perfMethod(t, "carbonserver.go", "ListenGRPC").Body, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok || len(call.Args) != 1 {
			return true
		}
		if selector, ok := call.Fun.(*ast.SelectorExpr); ok {
			if pkg, ok := selector.X.(*ast.Ident); ok && pkg.Name == "grpc" {
				if _, wanted := options[selector.Sel.Name]; wanted {
					options[selector.Sel.Name] = perfConstant(call.Args[0])
				}
			}
		}
		return true
	})
	for name, size := range options {
		if size != 4<<20 {
			t.Errorf("gRPC %s=%d, want 4 MiB", name, size)
		}
	}
}

// Mapped listings with at least 1,000,000 rows use at most 4 listing workers, capped by execution threads.
//
// Pin the dispatch cutoff without constructing a million-row input in a unit test.
func TestPerfParallelMetricListing(t *testing.T) {
	var cutoff, workers int64
	var capsAtThreads, parallel bool
	ast.Inspect(perfMethod(t, "snapshot_index.go", "appendMetricNames").Body, func(node ast.Node) bool {
		switch expr := node.(type) {
		case *ast.BinaryExpr:
			if expr.Op == token.LSS {
				cutoff = perfConstant(expr.Y)
			}
		case *ast.CallExpr:
			switch called := expr.Fun.(type) {
			case *ast.Ident:
				if called.Name == "min" && len(expr.Args) == 2 {
					workers = perfConstant(expr.Args[0])
					if threads, ok := expr.Args[1].(*ast.CallExpr); ok && len(threads.Args) == 1 {
						if selector, ok := threads.Fun.(*ast.SelectorExpr); ok {
							capsAtThreads = selector.Sel.Name == "GOMAXPROCS" && perfConstant(threads.Args[0]) == 0
						}
					}
				}
			case *ast.SelectorExpr:
				parallel = parallel || called.Sel.Name == "appendMetricNamesParallel"
			}
		}
		return true
	})
	if cutoff != 1_000_000 || workers != 4 || !capsAtThreads || !parallel {
		t.Fatalf("listing cutoff=%d, workers=%d, caps at execution threads=%t, parallel dispatch=%t", cutoff, workers, capsAtThreads, parallel)
	}
}

// Checking scan cancellation uses 2 separate nonblocking single-channel polls.
//
// The select shape determines whether the compiler calls the multi-channel select runtime.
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
