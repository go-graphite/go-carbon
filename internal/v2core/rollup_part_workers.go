package v2core

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/go-graphite/go-carbon/internal/v2part"
)

type rollupPartResult struct {
	path       string
	descriptor v2part.Descriptor
	err        error
}
type rollupPartWrites struct {
	done    chan struct{}
	results []rollupPartResult
}

// Output workers only create private immutable parts. The owner joins all of
// them before retaining descriptors and atomically ingesting the one frontier.
// Raw encoding/sorting can run concurrently without changing file fanout.
// seq is the seal's number, stamped on every part it writes (Provenance.Seq).
func (o *coreOwner) startRollupPartWrites(plan coreSealPlan, seq uint64) *rollupPartWrites {
	p := &rollupPartWrites{done: make(chan struct{}), results: make([]rollupPartResult, len(plan.Baseline)+len(plan.Parts))}
	workers := min(8, len(p.results))
	if workers == 0 {
		close(p.done)
		return p
	}
	for i := range p.results {
		p.results[i].path = filepath.Join(o.dir, fmt.Sprintf("stage-%020d-extra-%03d.sst", o.meta.NextPart, i))
	}
	source := o.partSource
	source.Seq = seq
	go func() {
		var wg sync.WaitGroup
		for worker := 0; worker < workers; worker++ {
			wg.Go(func() {
				for i := worker; i < len(p.results); i += workers {
					r := &p.results[i]
					if len(plan.Parts) > 0 {
						part := plan.Parts[i]
						part.Spec.Source.Incarnation = source.Incarnation
						part.Spec.Source.Stream = source.Stream
						part.Spec.Source.Seq = source.Seq
						r.descriptor, r.err = writePlannedRollupTuples(r.path, part)
					} else {
						r.descriptor, r.err = WriteDenseRollupPart(r.path, plan.Baseline[i], source)
					}
				}
			})
		}
		wg.Wait()
		close(p.done)
	}()
	return p
}
func (p *rollupPartWrites) cleanup() {
	<-p.done
	for _, r := range p.results {
		if r.path != "" {
			_ = os.Remove(r.path)
		}
	}
}
