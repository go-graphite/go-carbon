package downsize

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
	"sync"
	"time"
)

// syncJournalReplayChunk bounds the raw journal bytes held while rows decode.
const syncJournalReplayChunk = 64 << 20

// replaySyncJournal appends the journal rows after offset good to j and returns
// the offset after the last complete row. Copy-phase rows carry whole wave
// selections, so a large campaign's journal is tens of GB of JSON: decoding is
// the resume's dominant cost and runs on every CPU. Rows are still validated
// and applied strictly in file order, so the replayed state is identical to a
// serial read; a corrupt row reports the same byte offset.
func replaySyncJournal(f *os.File, path, identity string, good int64, j *syncJournal) (int64, error) {
	reader := bufio.NewReaderSize(f, 1<<20)
	workers := max(1, min(runtime.GOMAXPROCS(0), 32))
	started, from, rows := time.Now(), good, len(j.rows)
	defer func() {
		event("sync_journal_replayed", map[string]any{"rows": len(j.rows) - rows, "bytes": good - from, "seconds": time.Since(started).Seconds(), "workers": workers})
	}()
	type item struct {
		line []byte
		row  syncRow
		err  error
	}
	for eof := false; !eof; {
		var items []item
		size := 0
		for size < syncJournalReplayChunk {
			line, err := reader.ReadBytes('\n')
			if errors.Is(err, io.EOF) {
				eof = true // a torn final line is truncated by the caller
				break
			}
			if err != nil {
				return good, err
			}
			items = append(items, item{line: line})
			size += len(line)
		}
		if len(items) == 0 {
			break
		}
		var wg sync.WaitGroup
		per := (len(items) + workers - 1) / workers
		for start := 0; start < len(items); start += per {
			wg.Add(1)
			go func(part []item) {
				defer wg.Done()
				for i := range part {
					part[i].err = json.Unmarshal(part[i].line, &part[i].row)
				}
			}(items[start:min(start+per, len(items))])
		}
		wg.Wait()
		for i := range items {
			it := &items[i]
			if it.err != nil {
				return good, fmt.Errorf("journal %s: corrupt row at byte %d: %w", path, good, it.err)
			}
			good += int64(len(it.line))
			row := it.row
			if len(j.rows) == 0 && (row.Kind != "header" || row.Identity != identity) {
				return good, fmt.Errorf("journal %s: missing or invalid sync header; refusing fresh start", path)
			}
			if row.Kind == "header" && row.Identity != identity {
				return good, fmt.Errorf("journal %s belongs to another sync (%s); use a new --state", path, row.Identity)
			}
			j.rows = append(j.rows, row)
			j.progress.apply(row)
		}
	}
	return good, nil
}

// copyReceiptNames sizes the copied-name set before receipts replay into it.
func (j *syncJournal) copyReceiptNames() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	n := 0
	for _, r := range j.rows {
		if r.Kind == "copied" && (r.Phase == "missing" || r.Phase == "missing-batch") {
			n += len(r.Selected)
		}
	}
	return n
}
