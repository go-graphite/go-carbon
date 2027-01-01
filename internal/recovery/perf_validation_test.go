package recovery

import (
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"strings"
	"testing"
)

// Recovery record validation uses 262,144 records per range and at most 32 workers, capped by execution threads and range count.
func TestPerfRecoveryValidationWorkers(t *testing.T) {
	positions := token.NewFileSet()
	file, err := parser.ParseFile(positions, "index.go", nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	var batch, workers, launch string
	for _, declaration := range file.Decls {
		function, ok := declaration.(*ast.FuncDecl)
		if !ok || (function.Name.Name != "validateRecords" && function.Name.Name != "validateRecordsWithRangeSize") {
			continue
		}
		ast.Inspect(function.Body, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			var expression strings.Builder
			if err := format.Node(&expression, positions, call); err != nil {
				t.Fatal(err)
			}
			switch callee := call.Fun.(type) {
			case *ast.Ident:
				if callee.Name == "min" && len(call.Args) == 3 {
					workers = expression.String()
				}
			case *ast.SelectorExpr:
				if callee.Sel.Name == "validateRecordsWithRangeSize" {
					batch = expression.String()
				}
				if callee.Sel.Name == "Go" {
					launch = expression.String()
				}
			}
			return true
		})
	}
	if batch != "in.validateRecordsWithRangeSize(256 * 1024)" || workers != "min(32, runtime.GOMAXPROCS(0), len(ranges))" || !strings.Contains(launch, "in.validateRecordRange(") {
		t.Fatalf("validation batch=%q, workers=%q, parallel range scan=%q", batch, workers, launch)
	}
}
