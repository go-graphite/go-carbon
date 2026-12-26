package main

import (
	"bytes"
	"log"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPostReplayIdentifiesReturnedAndOmittedNames(t *testing.T) {
	local, donor := newFake(t), newFake(t)
	local.set("known.gap", base+step, math.NaN())
	local.set("known.intact", base+step, 123)
	donor.set("known.gap", base+step, 8)
	donor.set("known.intact", base+step, 999)
	donor.set("unknown.gap", base+step, -17)
	path := filepath.Join(t.TempDir(), "roster")
	if err := os.WriteFile(path, []byte("known.gap\nknown.intact\nunknown.gap\n"), 0600); err != nil {
		t.Fatal(err)
	}
	opt := testOptions(local, "", donor)
	opt.dryRun = true
	opt.lookback = 0
	opt.printGaps = 3
	opt.namesFile = path
	var lines bytes.Buffer
	oldWriter := log.Writer()
	log.SetOutput(&lines)
	defer log.SetOutput(oldWriter)
	report := runOK(t, opt)
	if report.Metrics["selected"] != 3 || report.Metrics["fillable_points"] != 2 {
		t.Fatalf("unexpected report: %+v", report.Metrics)
	}
	want := map[string]string{
		"known.gap":   "fillable=1 local_known=true",
		"unknown.gap": "fillable=1 local_known=false",
	}
	for name, status := range want {
		found := false
		for _, line := range strings.Split(lines.String(), "\n") {
			if strings.Contains(line, " gap "+name+": ") && strings.HasSuffix(line, status) {
				found = true
			}
		}
		if !found {
			t.Errorf("missing %s %s in %s", name, status, &lines)
		}
	}
	if strings.Contains(lines.String(), "gap known.intact:") {
		t.Fatalf("existing local point was not preserved: %s", &lines)
	}
}
