package buckyd

import (
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
)

// ListActivityPage is the /v1/transfer/list?changed_since=T response: the same
// catalog page as the plain list, with Changed[i] set when Names[i] may have
// been written at or after T. Clients use the object shape (instead of the plain
// list's JSON array) as the capability check; older servers ignore the query
// parameter and return the array.
type ListActivityPage struct {
	Names   []string
	Changed []bool
}

// listActivity marks a name changed when its stored activity is at or after
// since, unknown (legacy revision records), or still behind queued cache
// points. Every store mutation that can change points (writes, imports, native
// combines, reconcile, file migration) advances activity, so an unmarked name
// held exactly the same points at since.
func listActivity(page []chunkstore.Metadata, since int64, pending func(string) bool) ListActivityPage {
	out := ListActivityPage{Names: make([]string, len(page)), Changed: make([]bool, len(page))}
	threshold := time.Unix(since, 0)
	for i, m := range page {
		out.Names[i] = m.Name
		out.Changed[i] = m.LastUpdate.IsZero() || !m.LastUpdate.Before(threshold) || pending(m.Name)
	}
	return out
}
