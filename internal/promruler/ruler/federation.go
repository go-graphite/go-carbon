package ruler

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/go-graphite/go-carbon/internal/promruler/rulefederation"
)

type federationKey struct{}

type federationSources struct {
	configured []string
	ids        []string
	header     string
	err        error
	view       atomic.Pointer[sourceView]
}

type sourceView struct {
	ids    []string
	stable bool
}

func newFederationSources(configured []string) *federationSources {
	if len(configured) == 0 {
		return nil
	}
	ids, err := rulefederation.Scope(configured)
	f := &federationSources{configured: configured, ids: ids, header: strings.Join(ids, "|"), err: err}
	f.view.Store(&sourceView{ids: configured, stable: len(configured) == 1})
	return f
}

func (f *federationSources) runtime() []string {
	if f == nil {
		return nil
	}
	return f.view.Load().ids
}

func (f *federationSources) queried() {
	// Mimir 3.0.1 displays the configured list before evaluation. Each
	// query sorts and compacts its prefix while retaining the original length.
	// Publish a new view so runtime readers and concurrent queries can share it.
	for {
		before := f.view.Load()
		if before.stable {
			return
		}
		ids := slices.Clone(before.ids)
		slices.Sort(ids)
		copy(ids, slices.Compact(slices.Clone(ids)))
		if f.view.CompareAndSwap(before, &sourceView{ids: ids, stable: slices.Equal(ids, before.ids)}) {
			return
		}
	}
}

func (f *federationSources) sameConfig(other *federationSources) bool {
	if f == nil || other == nil {
		return f == other
	}
	return slices.Equal(f.configured, other.configured)
}

func (f *federationSources) queryScope(owner string, grants rulefederation.Grants) (string, error) {
	f.queried()
	if f.err != nil {
		return "", frontendQueryError(http.StatusUnauthorized, f.err.Error()+"\n")
	}
	if !grants.Allows(owner, f.ids) {
		return "", frontendQueryError(http.StatusForbidden, rulefederation.Denied+"\n")
	}
	return f.header, nil
}

func federationFromContext(ctx context.Context) *federationSources {
	f, _ := ctx.Value(federationKey{}).(*federationSources)
	return f
}

func frontendQueryError(status int, body string) error {
	return fmt.Errorf("rpc error: code = Code(%d) desc = %s", status, body)
}

func federatedHTTPError(res *http.Response) error {
	if res.StatusCode == http.StatusOK {
		return nil
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, maxQueryBytes+1))
	if err != nil {
		return fmt.Errorf("read federated query HTTP %d: %w", res.StatusCode, err)
	}
	if len(body) > maxQueryBytes {
		return fmt.Errorf("federated query HTTP %d exceeds response limit", res.StatusCode)
	}
	return frontendQueryError(res.StatusCode, string(body))
}
