package parse

import (
	"go/ast"
	"go/parser"
	"go/token"
	"strings"
	"testing"
)

// spec: A plaintext line with space and CRLF boundaries uses 0 generic trim calls and 0 heap allocations.
func TestPerfPlainBoundaries(t *testing.T) {
	source, err := parser.ParseFile(token.NewFileSet(), "plain.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, declaration := range source.Decls {
		function, ok := declaration.(*ast.FuncDecl)
		if !ok || function.Name.Name != "PlainLine" {
			continue
		}
		ast.Inspect(function.Body, func(node ast.Node) bool {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				return true
			}
			selector, ok := call.Fun.(*ast.SelectorExpr)
			if ok && strings.HasPrefix(selector.Sel.Name, "Trim") {
				t.Errorf("generic trim call in plaintext hot path: %s", selector.Sel.Name)
			}
			return true
		})
	}
	line := []byte(" \r\nmetric.path 5.25 1700000000\r\n ")
	if allocations := testing.AllocsPerRun(100, func() {
		name, value, stamp, err := PlainLine(line)
		if err != nil || string(name) != "metric.path" || &name[0] != &line[3] || value != 5.25 || stamp != 1700000000 {
			t.Fatalf("plaintext parse: %q %v %d: %v", name, value, stamp, err)
		}
	}); allocations != 0 {
		t.Fatalf("plaintext boundary handling allocated %g times", allocations)
	}
}

// spec: Parsing the value and timestamp of 1 plaintext line creates 0 heap copies of the number fields.
func TestPerfPlainNumbersDoNotAllocate(t *testing.T) {
	line := []byte("metric.path 0." + strings.Repeat("0", 60) + "1 " + strings.Repeat("0", 60) + "7")
	if allocations := testing.AllocsPerRun(100, func() {
		_, value, stamp, err := PlainLine(line)
		if err != nil || value <= 0 || stamp != 7 {
			t.Fatalf("long numeric fields: %g %d: %v", value, stamp, err)
		}
	}); allocations != 0 {
		t.Fatalf("numeric parsing allocated %g times", allocations)
	}
}
