package downsize

import (
	"bufio"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/downsize/ringplan"
)

type syncFillSelection struct {
	names  [][]string
	counts []int
	total  int
	sha256 string
}

func (c *syncCommand) loadFillSelection(ctx context.Context) error {
	horizon := time.Now().Add(-c.sync.settle).Unix()
	for _, w := range c.sync.windows {
		if w.Until > horizon {
			return fmt.Errorf("--fill-names window %s ends after the settle horizon", w.Name)
		}
	}
	owner, err := ringplan.TargetOwner(c.sync.ring, c.sync.to)
	if err != nil {
		return err
	}
	f, err := os.Open(c.fillNames)
	if err != nil {
		return fmt.Errorf("--fill-names: %w", err)
	}
	defer f.Close()
	hash := sha256.New()
	scan := bufio.NewScanner(io.TeeReader(f, hash))
	selection := &syncFillSelection{
		names: make([][]string, len(c.sync.from)), counts: make([]int, len(c.sync.from)),
	}
	lastSource, lastName := -1, ""
	for scan.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		index, name, ok := strings.Cut(scan.Text(), "\t")
		source, err := strconv.Atoi(index)
		if !ok || err != nil || source < 0 || source >= len(selection.names) ||
			index != strconv.Itoa(source) || source < lastSource || (source == lastSource && name <= lastName) ||
			name == "" || strings.TrimSpace(name) != name || strings.ContainsAny(name, "\t\x00") ||
			!utf8.ValidString(name) || chunkstore.ValidateMetricName(name) != nil {
			return fmt.Errorf("--fill-names line %d: expected unique donor index and valid metric name, sorted by donor then name", selection.total+1)
		}
		if !owner(name) {
			return fmt.Errorf("--fill-names line %d: target does not own %q", selection.total+1, name)
		}
		lastSource, lastName = source, name
		if !c.planOnly {
			selection.names[source] = append(selection.names[source], name)
		}
		selection.counts[source]++
		selection.total++
	}
	if err := scan.Err(); err != nil {
		return fmt.Errorf("--fill-names: %w", err)
	}
	if selection.total == 0 {
		return fmt.Errorf("--fill-names: no donor/name pairs")
	}
	selection.sha256 = fmt.Sprintf("%x", hash.Sum(nil))
	c.sync.fillSelection = selection
	return nil
}

func (c *syncCommand) printFillPlan() {
	type planWindow struct {
		Name  string `json:"name"`
		From  int64  `json:"from"`
		Until int64  `json:"until"`
	}
	windows := make([]planWindow, len(c.sync.windows))
	for i, window := range c.sync.windows {
		windows[i] = planWindow(window)
	}
	selection := c.sync.fillSelection
	pairs := make(map[string]int, len(c.sync.from))
	for i, source := range c.sync.from {
		pairs[source] = selection.counts[i]
	}
	event("sync_fill_plan", map[string]any{
		"engine": "native-window", "target": c.sync.to, "donors": c.sync.from,
		"ring": c.sync.ring, "windows": windows, "state": c.sync.state,
		"pairs_by_donor": pairs, "pairs": selection.total, "sha256": selection.sha256,
	})
}

func (s *syncer) runExplicitFill(ctx context.Context) error {
	selection := s.o.fillSelection
	const round = 1
	s.sum.Rounds = round
	s.phase("fill")
	if err := s.beginPhase("fill", round, selection.total); err != nil {
		return err
	}
	failed, work := 0, 0
	for src, names := range selection.names {
		if len(names) == 0 {
			continue
		}
		identity, err := s.fillIdentity(round, src, names)
		if err != nil {
			return err
		}
		receipts := s.j.find(func(row syncRow) bool {
			return row.Kind == "copied" && row.Phase == "fill" && row.Round == round &&
				row.Source == s.o.from[src] && row.Identity == identity && !row.Forbidden && len(row.Failed) == 0
		})
		if len(receipts) != 0 {
			s.sum.Filled += receipts[0].Copied
			s.prog.replayed.Add(int64(len(names)))
		} else {
			res, err := s.copyFrom(ctx, "fill", round, src, names)
			if err != nil {
				return err
			}
			if res.Forbidden {
				failed += len(names)
				continue
			}
			s.sum.Filled += res.Copied
			failed += len(res.Failed)
			work += len(names)
		}
		s.prog.finishCopy(len(names))
	}
	if failed > 0 {
		return fmt.Errorf("%w: %d explicit donor/name pairs unresolved; review the native receipts", ErrSyncResidual, failed)
	}
	return s.endPhase("fill", work)
}
