package prom

import (
	"bytes"
	"encoding/hex"
	"testing"
)

func TestSelectDiscoveryFrames(t *testing.T) {
	// Scalar v1 requests from the discovery frontend. The series request
	// carries the series hint and the tenant federation marker.
	series, err := DecodeSelectRequest(mustSelectHex(t, "0801120464656d6f2001280238015a06736572696573800101"))
	if err != nil || series.Tenant != "demo" || series.Start != 1 || series.End != 2 || !series.LabelsOnly || series.Label != "" {
		t.Fatalf("series request = %+v, %v", series, err)
	}
	label, err := DecodeSelectRequest(mustSelectHex(t, "0801120464656d6f200128024204726f6f6d"))
	if err != nil || label.Tenant != "demo" || label.Start != 1 || label.End != 2 || label.LabelsOnly || label.Label != "room" {
		t.Fatalf("label request = %+v, %v", label, err)
	}
	for _, req := range []string{"08013802", "08014201", "08015a0178", "0801800102"} {
		if _, err := DecodeSelectRequest(mustSelectHex(t, req)); err == nil {
			t.Errorf("accepted malformed discovery request %s", req)
		}
	}
	var out bytes.Buffer
	if err := WriteLabelResponse(t.Context(), &out, []string{"east", "west"}); err != nil {
		t.Fatal(err)
	}
	if want := mustSelectHex(t, "08011a04656173741a0477657374"); !bytes.Equal(out.Bytes(), want) {
		t.Fatalf("label frames = %x, want %x", out.Bytes(), want)
	}
	out.Reset()
	if err := WriteLabelResponse(t.Context(), &out, nil); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out.Bytes(), []byte{8, 1}) {
		t.Fatalf("empty discovery frame = %x", out.Bytes())
	}
}

func mustSelectHex(t *testing.T, s string) []byte {
	t.Helper()
	data, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return data
}
