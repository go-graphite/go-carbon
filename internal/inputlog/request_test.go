package inputlog

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRequestJournalRecovery(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	check := func(wantCheckpoint, wantPending uint64) *RequestLog {
		t.Helper()
		l, c, p, err := OpenRequestLog(root)
		if err != nil || c.Sequence != wantCheckpoint || p.Sequence != wantPending {
			t.Fatalf("checkpoint=%+v pending=%+v err=%v", c, p, err)
		}
		return l
	}
	check(0, 0)
	stage := filepath.Join(dir, requestName+".tmp")
	if err := os.WriteFile(stage, []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	log := check(0, 0)
	if err := log.Stage(RequestRecord{1, []byte("ordered payload")}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, checkpointName+".tmp"), []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	log = check(0, 1)
	if err := log.Checkpoint(RequestRecord{1, []byte("receipt state")}); err != nil {
		t.Fatal(err)
	}
	log = check(1, 0)
	if _, err := root.Stat(requestName); !os.IsNotExist(err) {
		t.Fatalf("covered request was not retired: %v", err)
	}
	if err := log.Stage(RequestRecord{2, []byte("ordered payload")}); err != nil {
		t.Fatal(err)
	}
	check(1, 2)
	path := filepath.Join(dir, requestName)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)-1] ^= 1
	if err := os.WriteFile(path, b, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := OpenRequestLog(root); err == nil {
		t.Fatal("accepted corrupt published request")
	}
}
