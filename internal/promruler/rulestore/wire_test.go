package rulestore

import (
	"bytes"
	"testing"
	"time"
)

func TestWireExtensionsSurviveUpdates(t *testing.T) {
	// Interleave unknown fields at the group, rule, label, and duration levels.
	// The Any also contains a field unknown to the application.
	groupExtension := appendInt(nil, 24, 91)
	ruleExtension := appendInt(nil, 22, 92)
	durationExtension := appendInt(nil, 23, 93)
	labelExtension := appendInt(nil, 25, 94)
	option := appendInt(appendText(nil, 1, "type.example/option"), 26, 95)
	raw := append(bytes.Clone(groupExtension), appendText(nil, 1, "group")...)
	raw = appendBytes(raw, 3, append(appendInt(nil, 1, 60), durationExtension...))
	rule := append(appendText(nil, 2, "record"), ruleExtension...)
	label := append(appendText(nil, 1, "site"), labelExtension...)
	rule = appendBytes(rule, 5, label)
	raw = appendBytes(raw, 4, rule)
	raw = appendBytes(raw, 9, option)
	raw = appendBytes(raw, 11, appendInt(nil, 1, 120))

	fromDisk, err := Decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	if got := Encode(fromDisk); !bytes.Equal(got, raw) {
		t.Fatalf("read-only round trip changed object: %x != %x", got, raw)
	}
	if got := fromDisk.EffectiveOffset(time.Minute); got != 2*time.Minute {
		t.Fatalf("legacy offset = %s", got)
	}

	update := Group{
		Name:        "group",
		Interval:    3 * time.Minute,
		QueryOffset: time.Minute,
		Rules: []Rule{
			{Record: "added", Expr: "vector(1)"},
			{Record: "record", Expr: "vector(2)", Labels: []Label{{Name: "site", Value: "test"}}},
		},
	}
	update.PreserveExtensions(fromDisk)
	modified, err := Decode(Encode(update))
	if err != nil {
		t.Fatal(err)
	}
	if modified.Interval != 3*time.Minute || modified.Rules[1].Expr != "vector(2)" || modified.Rules[1].Labels[0].Value != "test" {
		t.Fatalf("updated values missing: %+v", modified)
	}
	if got := modified.EffectiveOffset(7 * time.Minute); got != time.Minute {
		t.Fatalf("query offset = %s", got)
	}
	for name, pair := range map[string][2][]byte{
		"group":    {modified.wire.unknown, groupExtension},
		"rule":     {modified.Rules[1].wire.unknown, ruleExtension},
		"duration": {modified.wire.durations[3], durationExtension},
		"label":    {modified.Rules[1].Labels[0].unknown, labelExtension},
		"Any":      {modified.Options[0], option},
	} {
		if !bytes.Equal(pair[0], pair[1]) {
			t.Errorf("%s extension: %x != %x", name, pair[0], pair[1])
		}
	}
}

func TestDecodeMalformed(t *testing.T) {
	for name, input := range map[string][]byte{
		"broken tag":       {0x80},
		"top-level END":    {0x0c},
		"truncated string": {0x0a, 0x03, 0x61},
		"wrong wire type":  {0x08, 0x01},
		"invalid duration": appendBytes(nil, 3, appendInt(nil, 2, 1_000_000_000)),
		"overflowing time": appendBytes(nil, 3, appendInt(nil, 1, 9_223_372_037)),
		"bad option":       appendBytes(nil, 9, []byte{0x0a, 0x03, 0x61}),
		"bad nested label": appendBytes(nil, 14, []byte{0x0a, 0x03, 0x61}),
		"bad nested rule":  appendBytes(nil, 4, []byte{0x08, 0x01}),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Decode(input); err == nil {
				t.Fatalf("accepted malformed object %x", input)
			}
		})
	}
}
