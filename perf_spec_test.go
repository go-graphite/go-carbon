package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"strings"
	"testing"
)

func TestPairPerformanceSpec(t *testing.T) {
	const spec = "docs/spec/performance.md"
	data, err := os.ReadFile(spec)
	if err != nil {
		t.Fatal(err)
	}
	rules := make(map[string]int)
	for index, line := range strings.Split(string(data), "\n") {
		rule, ok := strings.CutPrefix(line, "- ")
		if !ok {
			continue
		}
		if previous, exists := rules[rule]; exists {
			t.Errorf("%s:%d: duplicate rule (also at line %d): %q", spec, index+1, previous, rule)
		}
		rules[rule] = index + 1
	}
	if len(rules) == 0 {
		t.Fatalf("%s: no performance rules", spec)
	}

	files := token.NewFileSet()
	paired := make(map[string]token.Position)
	err = fs.WalkDir(os.DirFS("."), ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			switch entry.Name() {
			case ".git", "vendor", "_vendor":
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(files, path, nil, parser.ParseComments|parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || !strings.HasPrefix(fn.Name.Name, "TestPerf") {
				continue
			}
			position := files.Position(fn.Pos())
			rule, _, _ := strings.Cut(fn.Doc.Text(), "\n")
			if _, exists := rules[rule]; !exists {
				t.Errorf("%s: %s has no performance rule matching %q", position, fn.Name.Name, rule)
				continue
			}
			if previous, exists := paired[rule]; exists {
				t.Errorf("%s: rule %q already paired with %s", position, rule, previous)
			}
			paired[rule] = position
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for rule, line := range rules {
		if _, exists := paired[rule]; !exists {
			t.Errorf("%s:%d: no TestPerf function documents %q", spec, line, rule)
		}
	}
}
