package helper

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
	"testing/synctest"
	"time"
)

// spec: A hard throttle with 4 permits emits 0 extra permits between refills and blocks rather than polling while idle.
func TestPerfHardThrottleDoesNotPoll(t *testing.T) {
	source, err := parser.ParseFile(token.NewFileSet(), "throttle.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, declaration := range source.Decls {
		function, ok := declaration.(*ast.FuncDecl)
		if !ok || function.Name.Name != "hardThrottle" {
			continue
		}
		ast.Inspect(function.Body, func(node ast.Node) bool {
			if branch, ok := node.(*ast.CommClause); ok && branch.Comm == nil {
				t.Fatal("hard throttle has a polling select")
			}
			return true
		})
	}
	synctest.Test(t, func(t *testing.T) {
		permits := make(chan bool, 4)
		exit := make(chan bool)
		defer close(exit)
		go hardThrottle(permits, 4)(exit)
		synctest.Wait()
		for range 4 {
			if !<-permits {
				t.Fatal("expected a usable permit")
			}
		}
		time.Sleep(time.Second - time.Nanosecond)
		if len(permits) != 0 {
			t.Fatal("refilled before one second elapsed")
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if len(permits) != 4 {
			t.Fatalf("refill gave %d permits, want 4", len(permits))
		}
	})
}
