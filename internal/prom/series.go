// Package prom encodes canonical Prometheus series identities.
//
// A series is stored as TENANT.METRIC.LABELS, where LABELS is the sorted
// non-name labels as k:v pairs joined by '#' ("_" when there are none). The
// tenant, metric name, label names and values are percent-encoded outside
// [A-Za-z0-9_-], so the name always has exactly three dot-separated nodes, no
// glob metacharacters.
package prom

import (
	"cmp"
	"encoding/binary"
	"errors"
	"iter"
	"slices"
	"strings"
)

// NameLabel is the label holding the metric name.
const NameLabel = "__name__"

// Label is one Prometheus label pair.
type Label struct {
	Name, Value string
}

var safeNameByte = func() (table [256]bool) {
	for c := range table {
		table[c] = c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
			c == '_' || c == '-'
	}
	return table
}()

const hexDigits = "0123456789ABCDEF"

func appendEscaped(dst []byte, s string) []byte {
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if safeNameByte[c] {
			continue
		}
		dst = append(dst, s[start:i]...)
		dst = append(dst, '%', hexDigits[c>>4], hexDigits[c&15])
		start = i + 1
	}
	return append(dst, s[start:]...)
}

// appendLegacyWriteValue skips eight safe ASCII bytes at a time in the
// ordinary remote-write path. The byte-wise encoder handles the rest.
func appendLegacyWriteValue(dst []byte, s string) []byte {
	const lanes = 0x0101010101010101
	const high = 0x80 * lanes
	i := 0
	for len(s)-i >= 8 {
		word := binary.LittleEndian.Uint64([]byte(s[i : i+8]))
		if word&high != 0 {
			break
		}
		lower := word | 0x20*lanes
		letters := asciiRange(lower, 'a'*lanes, 'z'*lanes)
		digits := asciiRange(word, '0'*lanes, '9'*lanes)
		dash := asciiRange(word, '-'*lanes, '-'*lanes)
		underscore := asciiRange(word, '_'*lanes, '_'*lanes)
		if (letters|digits|dash|underscore)&high != high {
			break
		}
		i += 8
	}
	return appendEscaped(append(dst, s[:i]...), s[i:])
}

// asciiRange sets the high bit of each byte in the inclusive range. With
// inputs below 128, the additions and subtractions cannot cross byte lanes.
func asciiRange(word, low, high uint64) uint64 {
	const top = 0x8080808080808080
	return (word + (top - low)) & ((top + high) - word)
}

func unescape(s string) (string, error) {
	escaped := false
	for i := 0; i < len(s); i++ {
		if safeNameByte[s[i]] {
			continue
		}
		if s[i] != '%' {
			return "", errors.New("prom: unescaped byte")
		}
		escaped = true
	}
	if !escaped {
		return s, nil
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] != '%' {
			b.WriteByte(s[i])
			continue
		}
		if i+2 >= len(s) {
			return "", errors.New("prom: truncated escape")
		}
		hi, lo := unhex(s[i+1]), unhex(s[i+2])
		if hi < 0 || lo < 0 {
			return "", errors.New("prom: bad escape")
		}
		b.WriteByte(byte(hi<<4 | lo))
		i += 2
	}
	return b.String(), nil
}

func unhex(c byte) int {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0')
	case c >= 'A' && c <= 'F':
		return int(c-'A') + 10
	case c >= 'a' && c <= 'f':
		return int(c-'a') + 10
	}
	return -1
}

// AppendName appends the go-carbon name of a series to dst. labels may be in
// any order; it is sorted in place. Labels with empty values are dropped, as in
// Prometheus.
func AppendName(dst []byte, tenant string, labels []Label) []byte {
	slices.SortFunc(labels, func(a, b Label) int { return cmp.Compare(a.Name, b.Name) })
	metric := ""
	for _, l := range labels {
		if l.Name == NameLabel {
			metric = l.Value
			break
		}
	}
	return AppendValidatedName(dst, tenant, metric, labels)
}

// AppendValidatedName appends the canonical name of a validated, sorted label
// set. metric is the value of its __name__ label.
func AppendValidatedName(dst []byte, tenant, metric string, labels []Label) []byte {
	return appendValidatedName(dst, tenant, metric, labels, false)
}

// AppendValidatedLegacyName appends the canonical name of a sorted, validated
// legacy label set. Legacy label names require no escaping.
func AppendValidatedLegacyName(dst []byte, tenant, metric string, labels []Label) []byte {
	return appendValidatedName(dst, tenant, metric, labels, true)
}

func appendValidatedName(dst []byte, tenant, metric string, labels []Label, legacy bool) []byte {
	dst = appendEscaped(dst, tenant)
	dst = append(dst, '.')
	dst = appendMetricName(dst, metric)
	dst = append(dst, '.')
	n := 0
	for _, l := range labels {
		if l.Name == NameLabel || l.Value == "" {
			continue
		}
		if n > 0 {
			dst = append(dst, '#')
		}
		if legacy {
			dst = append(dst, l.Name...)
		} else {
			dst = appendEscaped(dst, l.Name)
		}
		dst = append(dst, ':')
		if legacy {
			dst = appendLegacyWriteValue(dst, l.Value)
		} else {
			dst = appendEscaped(dst, l.Value)
		}
		n++
	}
	if n == 0 {
		dst = append(dst, '_')
	}
	return dst
}

// Name returns the go-carbon name of a series.
func Name(tenant string, labels []Label) string {
	return string(AppendName(nil, tenant, labels))
}

func appendMetricName(dst []byte, metric string) []byte {
	switch metric {
	case "":
		return append(dst, '_')
	case "_":
		return append(dst, "%5F"...)
	default:
		return appendEscaped(dst, metric)
	}
}

// MetricPrefix returns the TENANT.METRIC prefix shared by every series of one metric.
func MetricPrefix(tenant, metric string) string {
	b := appendEscaped(nil, tenant)
	b = append(b, '.')
	return string(appendMetricName(b, metric))
}

// TenantPrefix returns the TENANT node.
func TenantPrefix(tenant string) string {
	return string(appendEscaped(nil, tenant))
}

// Parse returns the tenant and sorted labels (including __name__) of a name
// produced by Name.
func Parse(name string) (tenant string, labels []Label, err error) {
	return ParseInto(name, nil)
}

// ParseInto is Parse with caller-owned storage for the label slice.
func ParseInto(name string, labels []Label) (tenant string, out []Label, err error) {
	labels = labels[:0]
	tenant, tokens, err := SplitName(name)
	if err != nil {
		return "", nil, err
	}
	if tokens.pairs != "_" {
		count := strings.Count(tokens.pairs, "#") + 1
		if tokens.metric != "._" {
			count++
		}
		labels = slices.Grow(labels, count)
	}
	for token := range tokens.Labels() {
		label, err := token.Decode()
		if err != nil {
			return "", nil, err
		}
		labels = append(labels, label)
	}
	slices.SortFunc(labels, func(a, b Label) int { return cmp.Compare(a.Name, b.Name) })
	for i := 1; i < len(labels); i++ {
		if labels[i-1].Name == labels[i].Name {
			return "", nil, errors.New("prom: duplicate label")
		}
	}
	return tenant, labels, nil
}

// NameTokens holds the encoded labels of a series name.
type NameTokens struct {
	metric, pairs string
}

// SplitName checks the series envelope and decodes the tenant. Decode the
// individual label tokens before using their values or validating label order.
func SplitName(name string) (string, NameTokens, error) {
	org, tail, _ := strings.Cut(name, ".")
	metric, pairs, ok := strings.Cut(tail, ".")
	if !ok || metric == "" || pairs == "" || strings.Contains(pairs, ".") {
		return "", NameTokens{}, errors.New("prom: not a series name")
	}
	tenant, err := unescape(org)
	// The metric token keeps its leading dot so it cannot collide with a
	// label pair, and can share the same string-keyed dictionary.
	return tenant, NameTokens{name[len(org) : len(org)+1+len(metric)], pairs}, err
}

// LabelToken identifies one label by its encoded bytes and position in the
// name. It can key a dictionary that decodes recurring labels only once.
type LabelToken string

// Labels yields the metric token first, followed by the remaining tokens in
// wire order. Label order and uniqueness are properties of the decoded names.
func (n NameTokens) Labels() iter.Seq[LabelToken] {
	return func(yield func(LabelToken) bool) {
		if n.metric != "._" && !yield(LabelToken(n.metric)) {
			return
		}
		if n.pairs != "_" {
			for pair := range strings.SplitSeq(n.pairs, "#") {
				if !yield(LabelToken(pair)) {
					return
				}
			}
		}
	}
}

// Decode validates and unescapes one label token.
func (t LabelToken) Decode() (Label, error) {
	if text, ok := strings.CutPrefix(string(t), "."); ok {
		metric, err := unescape(text)
		return Label{NameLabel, metric}, err
	}
	i := strings.IndexByte(string(t), ':')
	if i <= 0 || i == len(t)-1 {
		return Label{}, errors.New("prom: bad label pair")
	}
	k, err := unescape(string(t[:i]))
	if err != nil {
		return Label{}, err
	}
	if k == NameLabel {
		return Label{}, errors.New("prom: duplicate metric name")
	}
	v, err := unescape(string(t[i+1:]))
	return Label{k, v}, err
}
