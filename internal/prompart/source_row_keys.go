package prompart

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"sort"
	"unicode/utf8"
	"unsafe"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/prometheus/prometheus/model/labels"
)

// appendSourceRowKey encodes the exact TSDB label tuple. The same bytes
// identify a series in every part of a tenant and prefix each index row.
// Length prefixes keep empty values and delimiters unambiguous.
func appendSourceRowKey(b []byte, labels []prom.Label) []byte {
	b = binary.AppendUvarint(b, uint64(len(labels)))
	for _, label := range labels {
		b = appendText(b, label.Name)
		b = appendText(b, label.Value)
	}
	return b
}

func (p *partReader) readSourceRowKey() (labels.Labels, error) {
	return readSourceRowKey(p.index)
}

type rowKeyReader interface {
	io.Reader
	io.ByteReader
}

func readSourceRowKey(index rowKeyReader) (labels.Labels, error) {
	n, err := readSourceLabelCount(index)
	if err != nil {
		return labels.EmptyLabels(), err
	}
	remaining := uint64(v2part.MaxNameBytes)
	builder := labels.NewScratchBuilder(32)
	readText := func() (string, error) {
		n, err := readSourceLabelSize(index, &remaining)
		if err != nil {
			return "", err
		}
		b := make([]byte, n)
		if _, err := io.ReadFull(index, b); err != nil {
			return "", err
		}
		if !utf8.Valid(b) {
			return "", errors.New("invalid UTF-8 in source row key")
		}
		return string(b), nil
	}
	var previous string
	for range n {
		name, err := readText()
		if err != nil {
			return labels.EmptyLabels(), err
		}
		if name <= previous {
			return labels.EmptyLabels(), errors.New("unordered source row labels")
		}
		value, err := readText()
		if err != nil {
			return labels.EmptyLabels(), err
		}
		builder.Add(name, value)
		previous = name
	}
	return builder.Labels(), nil
}

func readSourceLabelCount(index rowKeyReader) (uint64, error) {
	n, err := binary.ReadUvarint(index)
	if err == nil && n > uint64(v2part.MaxNameBytes)/2 {
		err = errors.New("source row has too many labels")
	}
	return n, err
}

func readSourceLabelSize(index rowKeyReader, remaining *uint64) (uint64, error) {
	n, err := binary.ReadUvarint(index)
	if err != nil {
		return 0, err
	}
	if n >= *remaining {
		return 0, errors.New("source row key exceeds limit")
	}
	*remaining -= n + 1
	return n, nil
}

// A sparse walk keeps text and offsets only until the next row. Promoting
// only matched rows keeps rejected tuples out of the labels representation.
type sourceRowKeyScratch struct {
	text  []byte
	pairs []sourceRowPair
}

type sourceRowPair struct {
	start, value, end int
}

func (s *sourceRowKeyScratch) read(index rowKeyReader) error {
	s.text, s.pairs = s.text[:0], s.pairs[:0]
	n, err := readSourceLabelCount(index)
	if err != nil {
		return err
	}
	remaining := uint64(v2part.MaxNameBytes)
	readText := func() error {
		size, err := readSourceLabelSize(index, &remaining)
		if err != nil {
			return err
		}
		data, field := appendRowText(s.text, int(size))
		s.text = data
		if _, err := io.ReadFull(index, field); err != nil {
			return err
		}
		if !utf8.Valid(field) {
			return errors.New("invalid UTF-8 in source row key")
		}
		return nil
	}
	for range n {
		start := len(s.text)
		if err := readText(); err != nil {
			return err
		}
		value := len(s.text)
		if start == value {
			return errors.New("unordered source row labels")
		}
		if size := len(s.pairs); size != 0 {
			prev := s.pairs[size-1]
			if bytes.Compare(s.text[prev.start:prev.value], s.text[start:value]) >= 0 {
				return errors.New("unordered source row labels")
			}
		}
		if err := readText(); err != nil {
			return err
		}
		s.pairs = append(s.pairs, sourceRowPair{start, value, len(s.text)})
	}
	return nil
}

func (s *sourceRowKeyScratch) string(start, end int) string {
	data := s.text[start:end]
	return unsafe.String(unsafe.SliceData(data), len(data))
}

func (s *sourceRowKeyScratch) value(name string) string {
	i := sort.Search(len(s.pairs), func(i int) bool {
		p := s.pairs[i]
		return s.string(p.start, p.value) >= name
	})
	if i < len(s.pairs) {
		p := s.pairs[i]
		if s.string(p.start, p.value) == name {
			return s.string(p.value, p.end)
		}
	}
	return ""
}

func (s *sourceRowKeyScratch) matches(matchers []*labels.Matcher) bool {
	for _, matcher := range matchers {
		if !matcher.Matches(s.value(matcher.Name)) {
			return false
		}
	}
	return true
}

func (s *sourceRowKeyScratch) labels(builder *labels.ScratchBuilder) labels.Labels {
	return handoffLabels(builder, func(builder *labels.ScratchBuilder) {
		for _, p := range s.pairs {
			builder.Add(s.string(p.start, p.value), s.string(p.value, p.end))
		}
	})
}

// appendRowText reads borrowed text into scratch without retaining the
// reader's current frame. Growth is bounded by the validated key budget.
func appendRowText(dst []byte, n int) ([]byte, []byte) {
	start := len(dst)
	dst = slices.Grow(dst, n)[:start+n]
	return dst, dst[start:]
}
