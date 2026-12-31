package v2daemon

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// ReadApplication parses a single bounded batch of named archive rows from
// newline-delimited JSON, as emitted by storectl native scan -data-only.
func ReadApplication(input io.Reader) iter.Seq2[v2part.Row, error] {
	return func(yield func(v2part.Row, error) bool) {
		const maxBatchInput = 64 << 20
		limited := &io.LimitedReader{R: input, N: maxBatchInput + 1}
		scanner := bufio.NewScanner(limited)
		scanner.Buffer(make([]byte, 4096), 4*v2part.MaxNameBytes)
		line := 0
		for scanner.Scan() {
			line++
			var row v2part.Row
			if err := json.Unmarshal(scanner.Bytes(), &row); err != nil {
				yield(v2part.Row{}, fmt.Errorf("native replay line %d: %w", line, err))
				return
			}
			if !yield(row, nil) {
				return
			}
		}
		if err := scanner.Err(); err != nil {
			yield(v2part.Row{}, err)
		} else if limited.N == 0 {
			yield(v2part.Row{}, errors.New("native replay batch exceeds input byte limit"))
		}
	}
}
