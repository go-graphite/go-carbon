package prom

import (
	"bytes"
	"reflect"
	"sort"
	"strings"
	"testing"
)

func checkNameRoundTrip(t *testing.T, tenant string, input []Label) {
	t.Helper()
	labels := append([]Label(nil), input...)
	prefix := []byte("prefix:")
	encoded := AppendName(append([]byte(nil), prefix...), tenant, labels)
	if !bytes.HasPrefix(encoded, prefix) {
		t.Fatal("AppendName overwrote its destination")
	}
	name := string(encoded[len(prefix):])
	if strings.Count(name, ".") != 2 || strings.ContainsAny(name, "*?[]{}()/\\,; ") {
		t.Fatalf("unsafe series name: %q", name)
	}
	gotTenant, got, err := Parse(name)
	if err != nil {
		t.Fatal(err)
	}
	var want []Label
	for _, l := range input {
		if l.Value != "" {
			want = append(want, l)
		}
	}
	sort.Slice(want, func(i, j int) bool { return want[i].Name < want[j].Name })
	if gotTenant != tenant || !reflect.DeepEqual(got, want) {
		t.Fatalf("Parse(%q) = %q, %q; want %q, %q", name, gotTenant, got, tenant, want)
	}
	if !sort.SliceIsSorted(labels, func(i, j int) bool { return labels[i].Name < labels[j].Name }) {
		t.Fatal("AppendName did not sort labels")
	}
}

func TestNameRoundTrip(t *testing.T) {
	for i := 0; i < 256; i++ {
		s := string([]byte{byte(i)})
		checkNameRoundTrip(t, s, []Label{{"z", s}, {NameLabel, s}, {"a", "value"}, {"empty", ""}})
	}
	var all []byte
	for i := 0; i < 256; i++ {
		all = append(all, byte(i))
	}
	checkNameRoundTrip(t, string(all), []Label{{NameLabel, string(all)}, {"label", string(all)}})
	for _, labels := range [][]Label{nil, {}, {{NameLabel, "up"}}, {{"empty", ""}}, {{NameLabel, ""}, {"z", ""}, {"a", "1"}}} {
		checkNameRoundTrip(t, "", labels)
	}
}

func TestNameEncoding(t *testing.T) {
	labels := []Label{{"z", "a.b#c:d%"}, {NameLabel, "cpu.total"}, {"a", "-az_AZ09"}, {"drop", ""}}
	if got, want := Name("t.e", labels), "t%2Ee.cpu%2Etotal.a:-az_AZ09#z:a%2Eb%23c%3Ad%25"; got != want {
		t.Fatalf("Name = %q, want %q", got, want)
	}
	if got := MetricPrefix("t.e", "cpu.total"); got != "t%2Ee.cpu%2Etotal" {
		t.Fatal(got)
	}
	if got := TenantPrefix("t.e"); got != "t%2Ee" {
		t.Fatal(got)
	}
	if got := MetricPrefix("t", "_"); got != "t.%5F" {
		t.Fatal(got)
	}
}

func TestParseMalformedNames(t *testing.T) {
	for _, name := range []string{"", "t.m", "t.m._.extra", "t.._", "t.m.", "t.m.key", "t.m.:v", "t.m.k:", "t.m.k:v#", "t.m.k:v:k", "t.m.k:v#k:w", "t.m.__name__:other", "t.m.k:raw/value", "t.m.k:raw value", "%x.m._", "t.%.k:v", "t.m.k:%0", "t.m.k:%gg", "t.m.%GG:v"} {
		t.Run(name, func(t *testing.T) {
			if tenant, labels, err := Parse(name); err == nil {
				t.Fatalf("accepted malformed name %q: %q %v", name, tenant, labels)
			}
		})
	}
}

func FuzzNameRoundTrip(f *testing.F) {
	f.Add("tooling", "up", "a.b#c:d%", "")
	f.Add("", "_", "\x00\xff", "[]{}")
	f.Add("t", "", "", "")
	f.Fuzz(func(t *testing.T, tenant, metric, a, z string) {
		checkNameRoundTrip(t, tenant, []Label{{"z", z}, {NameLabel, metric}, {"a", a}, {"empty", ""}})
	})
}

func TestLegacyWriteValueEncoding(t *testing.T) {
	for i := range 24 {
		for value := range 256 {
			input := []byte("Ab09_-ZzaB89_-yYaA01_-Bz")
			input[i] = byte(value)
			got := string(appendLegacyWriteValue([]byte("prefix:"), string(input)))
			want := string(appendEscaped([]byte("prefix:"), string(input)))
			if got != want {
				t.Fatalf("byte %#x at %d: %q, want %q", value, i, got, want)
			}
		}
	}
}
