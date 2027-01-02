package chunkstore

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

// spec: The vendored Pebble cache bounds unproductive cold-hand passes at 512.
func TestPerfPebbleColdHandBudget(t *testing.T) {
	const source = "../../vendor/github.com/cockroachdb/pebble/internal/cache/clockpro.go"
	file, err := parser.ParseFile(token.NewFileSet(), source, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	const budget = "coldScanLimit"
	constant, guarded := false, false
	for _, declaration := range file.Decls {
		switch declaration := declaration.(type) {
		case *ast.GenDecl:
			if declaration.Tok != token.CONST {
				continue
			}
			for _, spec := range declaration.Specs {
				value := spec.(*ast.ValueSpec)
				for index, name := range value.Names {
					if name.Name == budget && index < len(value.Values) {
						literal, ok := value.Values[index].(*ast.BasicLit)
						constant = ok && literal.Value == "512"
					}
				}
			}
		case *ast.FuncDecl:
			if declaration.Name.Name != "runHandCold" {
				continue
			}
			ast.Inspect(declaration, func(node ast.Node) bool {
				if comparison, ok := node.(*ast.BinaryExpr); ok && comparison.Op == token.GEQ {
					left, leftOK := comparison.X.(*ast.SelectorExpr)
					right, rightOK := comparison.Y.(*ast.Ident)
					guarded = guarded || leftOK && rightOK && left.Sel.Name == "coldPasses" && right.Name == budget
				}
				return true
			})
		}
	}
	if !constant || !guarded {
		t.Fatalf("cold hand budget: constant=%t, reclamation guard=%t", constant, guarded)
	}
}
