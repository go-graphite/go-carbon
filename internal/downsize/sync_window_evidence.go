package downsize

import (
	"context"
	"errors"

	"github.com/go-graphite/go-carbon/buckyd"
)

// A normal native selection deliberately omits queued or revised names. For
// that dirty set only, bounded sum-v1 reads can still prove committed points.
// Empty windows additionally require resolved live evidence on both sides of
// the read. Whole-history activity is not a reason to reject an empty window.
type syncWindowEvidence struct {
	Source  string                    `json:"source"`
	Name    string                    `json:"name"`
	Window  syncRange                 `json:"window"`
	Digests []syncDigest              `json:"digests"`
	Before  buckyd.ExpirationEvidence `json:"before"`
	After   buckyd.ExpirationEvidence `json:"after"`
}

type windowEvidenceBackend interface {
	expirationEvidenceBackend
	SumDigest(context.Context, string, []string, int64, int64, int64) (map[string][]syncDigest, error)
}

type syncWindowEvidenceResult struct {
	positive, empty, expected, known bool
	evidence                         []syncWindowEvidence
}

func (s *syncer) resolveWindowEvidence(ctx context.Context, source string, names []string) (map[string]syncWindowEvidenceResult, error) {
	out := map[string]syncWindowEvidenceResult{}
	backend, ok := s.b.(windowEvidenceBackend)
	if !ok {
		return out, nil
	}
	allEmpty := map[string]bool{}
	unknown := map[string]bool{}
	receipts := map[string][]syncWindowEvidence{}
	for _, n := range names {
		allEmpty[n] = true
	}
	for _, donor := range s.o.from {
		before, err := backend.ExpirationEvidence(ctx, donor, names, false)
		if err != nil {
			return nil, err
		}
		// A peer may not have an original skipped row of its own. Its cold
		// queued writes still need the same targeted read-export flush before
		// all-donor emptiness can resolve; polling alone cannot persist them.
		if donor != source && !s.o.noCopy {
			if refresh, ok := s.b.(interface {
				prepareWindowSelection(context.Context, string, []string) error
			}); ok {
				var pending []string
				for _, n := range names {
					if before[n].Pending {
						pending = append(pending, n)
					}
				}
				if len(pending) > 0 {
					if err := refresh.prepareWindowSelection(ctx, donor, pending); err != nil {
						return nil, err
					}
					before, err = backend.ExpirationEvidence(ctx, donor, names, false)
					if err != nil {
						return nil, err
					}
				}
			}
		}
		local := map[string]syncWindowEvidenceResult{}
		for _, n := range names {
			local[n] = syncWindowEvidenceResult{empty: true}
		}
		for _, w := range s.copyWindows() {
			got, err := backend.SumDigest(ctx, donor, names, 0, w.From, w.Until)
			if errors.Is(err, errSyncNoDigest) {
				return out, nil
			}
			if err != nil {
				return nil, err
			}
			for _, n := range names {
				r := local[n]
				for _, d := range got[n] {
					r.positive = r.positive || d.Count > 0
				}
				r.evidence = append(r.evidence, syncWindowEvidence{Source: donor, Name: n, Window: w, Digests: got[n], Before: before[n]})
				local[n] = r
			}
		}
		after, err := backend.ExpirationEvidence(ctx, donor, names, false)
		if err != nil {
			return nil, err
		}
		for _, n := range names {
			r := local[n]
			b, bKnown := before[n]
			a, aKnown := after[n]
			r.known = bKnown && aKnown
			r.positive = r.positive && r.known
			r.empty = !r.positive && bKnown && aKnown && !b.Pending && !a.Pending
			for i := range r.evidence {
				r.evidence[i].After = a
			}
			receipts[n] = append(receipts[n], r.evidence...)
			allEmpty[n] = allEmpty[n] && r.empty
			unknown[n] = unknown[n] || !r.positive && !r.empty
			if donor == source {
				out[n] = r
			}
		}
	}
	for _, n := range names {
		r := out[n]
		r.expected = allEmpty[n]
		if unknown[n] {
			r.empty = false
		}
		if r.expected {
			r.evidence = receipts[n]
		}
		out[n] = r
	}
	return out, nil
}
