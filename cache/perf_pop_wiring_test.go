package cache

import (
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"slices"
	"strings"
	"testing"
)

// spec: Popping a queued metric probes the authoritative shard table once, with or without confirmation.
func TestPerfCachePopSingleProbe(t *testing.T) {
	for _, method := range []string{"Pop", "PopNotConfirmed"} {
		calls := perfCallsOn(t, "cache.go", method, "shard.items")
		if !slices.Equal(calls, []string{"popHashed"}) {
			t.Errorf("%s: shard table calls = %v, want a single find-and-remove call", method, calls)
		}
	}
	if t.Failed() {
		return
	}
	calls := perfCallsOn(t, "items.go", "popHashed", "m")
	probes := slices.DeleteFunc(calls, func(call string) bool {
		return call == "invalidateDeadline" || call == "rehashStep"
	})
	if !slices.Equal(probes, []string{"getHashedSlot"}) {
		t.Fatalf("popHashed: authoritative table probes = %v, want one slot lookup", probes)
	}
}

func perfCallsOn(t *testing.T, path, method, receiver string) []string {
	t.Helper()
	positions := token.NewFileSet()
	file, err := parser.ParseFile(positions, path, nil, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	for _, declaration := range file.Decls {
		fn, ok := declaration.(*ast.FuncDecl)
		if !ok || fn.Name.Name != method {
			continue
		}
		var calls []string
		for node := range ast.Preorder(fn.Body) {
			call, ok := node.(*ast.CallExpr)
			if !ok {
				continue
			}
			selector, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				continue
			}
			var target strings.Builder
			if err := format.Node(&target, positions, selector.X); err != nil {
				t.Fatal(err)
			}
			if target.String() == receiver {
				calls = append(calls, selector.Sel.Name)
			}
		}
		return calls
	}
	t.Fatalf("%s: method %s not found", path, method)
	return nil
}
