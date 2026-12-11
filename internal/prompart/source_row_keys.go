package prompart

import (
	"encoding/binary"
	"errors"
	"io"
	"unicode/utf8"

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
	n, err := binary.ReadUvarint(index)
	if err != nil {
		return labels.EmptyLabels(), err
	}
	remaining := uint64(v2part.MaxNameBytes)
	if n > remaining/2 {
		return labels.EmptyLabels(), errors.New("source row has too many labels")
	}
	builder := labels.NewScratchBuilder(32)
	readText := func() (string, error) {
		n, err := binary.ReadUvarint(index)
		if err != nil {
			return "", err
		}
		if n >= remaining {
			return "", errors.New("source row key exceeds limit")
		}
		remaining -= n + 1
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
