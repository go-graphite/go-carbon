package rulestore

import (
	"bytes"
	"encoding/hex"
	"testing"
	"time"
)

func TestMimirWireGolden(t *testing.T) {
	// Captured from Mimir 3.0.1 by posting an invented group with both
	// spellings of the evaluation offset set to the same value.
	const golden = "0a04626f7468120564656c61791a00221d0a09766563746f72283129120c666978747572653a72756c6522006a00320866697874757265735a0208786a020878"
	want, err := hex.DecodeString(golden)
	if err != nil {
		t.Fatal(err)
	}
	group := Group{
		Name: "both", Namespace: "delay", User: "fixtures",
		QueryOffset: 2 * time.Minute, EvaluationDelay: 2 * time.Minute,
		Rules: []Rule{{Expr: "vector(1)", Record: "fixture:rule"}},
	}
	if got := Encode(group); !bytes.Equal(got, want) {
		t.Fatalf("wire bytes = %x, want %x", got, want)
	}
	got, err := Decode(want)
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != group.Name || got.Namespace != group.Namespace || got.User != group.User ||
		got.QueryOffset != group.QueryOffset || got.EvaluationDelay != group.EvaluationDelay ||
		len(got.Rules) != 1 || got.Rules[0].Expr != "vector(1)" || got.Rules[0].Record != "fixture:rule" {
		t.Fatalf("decoded group = %+v", got)
	}
}

func TestPaddedObjectKeys(t *testing.T) {
	k := Key{Tenant: "test", Namespace: "../", Group: "é"}
	const want = "rules/test/Li4v/w6k="
	object, err := k.ObjectKey()
	if err != nil || object != want {
		t.Fatalf("ObjectKey() = %q, %v", object, err)
	}
	parsed, err := ParseKey(want)
	if err != nil || parsed != k {
		t.Fatalf("ParseKey() = %+v, %v", parsed, err)
	}
	for _, bad := range []string{
		"rules/test/Li4v/w6k", "rules/test/Li4v/w6l=", "rules/test//w6k=",
		"rules/test/Li4v/w6k=/tail", "rules/../Li4v/w6k=", "rules//Li4v/w6k=",
	} {
		if _, err := ParseKey(bad); err == nil {
			t.Errorf("accepted noncanonical or unsafe key %q", bad)
		}
	}
}
