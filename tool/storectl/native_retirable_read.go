package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/go-graphite/go-carbon/carbonserver"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon/moveadmin"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2read"
	"github.com/go-graphite/go-carbon/internal/v2root"
)

type retirableGraphiteRead struct {
	root  *os.Root
	empty http.Handler
	now   func() time.Time
	trie  bool

	mu     sync.Mutex
	owner  *v2core.Engine
	lease  *os.File
	reader *v2read.Reader
	active http.Handler
}

func openRetirableGraphite(ctx context.Context, root string, now func() time.Time, trie bool) (_ *retirableGraphiteRead, err error) {
	dir, err := os.OpenRoot(root)
	if err != nil {
		return nil, err
	}
	h := &retirableGraphiteRead{
		root: dir, now: now, trie: trie,
		empty: carbonserver.NewNativeReadHandler(v2read.NewEmpty(), now, trie),
	}
	if _, err := h.handler(ctx); err != nil {
		return nil, errors.Join(err, h.Close())
	}
	return h, nil
}

func (h *retirableGraphiteRead) Close() error {
	err := h.root.Close()
	if h.reader != nil {
		err = errors.Join(err, h.reader.Close(), h.owner.Close(), h.lease.Close())
	}
	return err
}

func (h *retirableGraphiteRead) handler(ctx context.Context) (http.Handler, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, err := h.root.Lstat(v2root.NativeCatalogDir)
	if errors.Is(err, os.ErrNotExist) {
		detached, checkErr := moveadmin.GraphiteDetached(h.root)
		if detached {
			return h.empty, nil
		}
		if checkErr != nil {
			return nil, checkErr
		}
		// A rollback may have reattached the catalog since the first read.
		_, err = h.root.Lstat(v2root.NativeCatalogDir)
	}
	if err != nil {
		return nil, err
	}
	if h.active == nil {
		owner, lease, err := v2core.OpenRetirableReadOnly(ctx, h.root.Name())
		if err != nil {
			detached, checkErr := moveadmin.GraphiteDetached(h.root)
			if detached {
				return h.empty, nil
			}
			return nil, errors.Join(err, checkErr)
		}
		reader, err := v2read.New(ctx, owner)
		if err != nil {
			return nil, errors.Join(err, owner.Close(), lease.Close())
		}
		h.owner, h.lease, h.reader = owner, lease, reader
		h.active = carbonserver.NewNativeReadHandler(reader, h.now, h.trie)
	}
	return h.active, nil
}

func (h *retirableGraphiteRead) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	handler, err := h.handler(r.Context())
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		http.Error(w, "native archive unavailable", http.StatusServiceUnavailable)
		return
	}
	handler.ServeHTTP(w, r)
}
