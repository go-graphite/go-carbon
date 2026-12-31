package downsize

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// syncChangedSince is the --changed-since flag: Unix seconds, also accepted
// as RFC3339. String renders seconds so a saved config round-trips exactly.
type syncChangedSince int64

func (c *syncChangedSince) String() string {
	if c == nil || *c == 0 {
		return ""
	}
	return strconv.FormatInt(int64(*c), 10)
}

func (c *syncChangedSince) Set(v string) error {
	v = strings.TrimSpace(v)
	if v == "" {
		*c = 0
		return nil
	}
	if n, err := strconv.ParseInt(v, 10, 64); err == nil {
		if n <= 0 {
			return errors.New("--changed-since must be positive Unix seconds or RFC3339")
		}
		*c = syncChangedSince(n)
		return nil
	}
	t, err := time.Parse(time.RFC3339, v)
	if err != nil || t.Unix() <= 0 {
		return fmt.Errorf("--changed-since %q: want Unix seconds or RFC3339", v)
	}
	*c = syncChangedSince(t.Unix())
	return nil
}

// --changed-since narrows window scope to donor names written after an
// earlier sync's verified horizon. READY attests every name, so it cannot use
// the narrowed scope; --names already fixes the scope by itself.
func (c *syncCommand) validateChangedSince() error {
	if c.sync.changedSince == 0 {
		return nil
	}
	if len(c.sync.windows) == 0 || c.sync.fullHistory {
		return errors.New("--changed-since requires --window --no-full-history")
	}
	if c.copy.names != "" {
		return errors.New("--changed-since and --names are exclusive")
	}
	if !c.ready.noReady || c.ready.proofBlock != "" {
		return errors.New("--changed-since leaves unchanged names unverified; READY attests every name, remove --ready/--ready-block or --changed-since")
	}
	if c.sync.changedSince >= c.sync.windows[0].Until {
		for _, w := range c.sync.windows {
			if c.sync.changedSince < w.Until {
				return nil
			}
		}
		return errors.New("--changed-since is at or after every --window end; nothing could change inside them")
	}
	return nil
}

// syncChangedLister is the optional backend half of --changed-since. changed
// is parallel to names; nil means the store cannot tell (an older server),
// so every name it lists stays in scope.
type syncChangedLister interface {
	ListChanged(ctx context.Context, store, prefix, after string, limit int, since int64) (names []string, changed []bool, err error)
}

// syncNamePage is one catalog page. changed is nil unless --changed-since is
// set and the store reports activity.
type syncNamePage struct {
	names   []string
	changed []bool
}

// listPage lists one donor page with activity when --changed-since is set.
// The target keeps the plain list: its own writes say nothing about donors.
func (s *syncer) listPage(ctx context.Context, store, after string) (syncNamePage, error) {
	if lister, ok := s.b.(syncChangedLister); ok && s.o.changedSince > 0 && store != s.o.to {
		names, changed, err := lister.ListChanged(ctx, store, s.o.prefix, after, syncListPage, s.o.changedSince)
		if err == nil && changed == nil {
			s.changedUnsupported(store)
		}
		return syncNamePage{names, changed}, err
	}
	names, err := s.b.List(ctx, store, s.o.prefix, after, syncListPage)
	if err == nil && s.o.changedSince > 0 && store != s.o.to {
		s.changedUnsupported(store)
	}
	return syncNamePage{names: names}, err
}

func (s *syncer) changedUnsupported(store string) {
	if _, seen := s.changedFallback.LoadOrStore(store, true); !seen {
		event("sync_changed_since_unsupported", map[string]any{"store": store, "changed_since": s.o.changedSince, "level": "WARN", "scope": "every name this donor holds stays in scope"})
	}
}

// syncActivityPage mirrors buckyd.ListActivityPage.
type syncActivityPage struct {
	Names   []string
	Changed []bool
}

// ListChanged reads /v1/transfer/list?changed_since=T. A server without
// activity listing ignores the parameter and answers the plain JSON array;
// that shape is the capability check and yields changed == nil.
func (b *syncLiveBackend) ListChanged(ctx context.Context, store, prefix, after string, limit int, since int64) ([]string, []bool, error) {
	if learned := b.listLimit.Load(); learned > 0 {
		limit = min(limit, int(learned))
	}
	query := url.Values{"after": {after}, "limit": {strconv.Itoa(limit)}, "changed_since": {strconv.FormatInt(since, 10)}}
	if prefix != "" {
		query.Set("prefix", prefix)
	}
	var raw json.RawMessage
	err := b.wait(ctx, "list", store, func() error {
		for {
			raw = nil
			_, err := b.m.requestOnce(ctx, store, "/v1/transfer/list?"+query.Encode(), nil, &raw)
			if !errors.Is(err, io.ErrUnexpectedEOF) || limit <= 1 {
				return err
			}
			limit /= 2
			b.listLimit.Store(int64(limit))
			query.Set("limit", strconv.Itoa(limit))
			event("sync_list_page_reduced", map[string]any{"store": store, "limit": limit, "error": err.Error()})
		}
	})
	if err != nil {
		return nil, nil, err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && trimmed[0] == '[' {
		var names []string
		if err := json.Unmarshal(trimmed, &names); err != nil {
			return nil, nil, fmt.Errorf("list %s: %w", store, err)
		}
		return names, nil, nil
	}
	var page syncActivityPage
	if err := json.Unmarshal(trimmed, &page); err != nil {
		return nil, nil, fmt.Errorf("list %s: %w", store, err)
	}
	if len(page.Changed) != len(page.Names) {
		return nil, nil, fmt.Errorf("list %s: %d activity flags for %d names", store, len(page.Changed), len(page.Names))
	}
	if page.Names == nil {
		page.Names, page.Changed = []string{}, []bool{}
	}
	return page.Names, page.Changed, nil
}
