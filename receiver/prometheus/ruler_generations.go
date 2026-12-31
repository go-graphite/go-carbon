package prometheus

import (
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/rulergen"
	publicprom "github.com/go-graphite/go-carbon/prom"
)

type rulerGenerationSink interface {
	AppendPrometheusRuler(context.Context, string, []prom.WriteSeries, time.Time, rulergen.Stamp, [sha256.Size]byte, error) (rejected, err error)
}

func (rcv *Receiver) requiresWriteToken(tenant string) bool {
	if len(rcv.tokens) != 0 {
		return true
	}
	_, rulerOnly := rcv.rulerTokens[tenant]
	return rulerOnly
}

func (rcv *Receiver) rulerStamp(w http.ResponseWriter, r *http.Request, tenant string) (*rulergen.Stamp, bool) {
	token, configured := rcv.rulerTokens[tenant]
	values := r.Header.Values(rulergen.Header)
	if !configured || !matchWriteToken(token, r.Header.Values("Authorization")) {
		if len(values) != 0 {
			if !rcv.requiresWriteToken(tenant) || rcv.authorized(tenant, r.Header.Values("Authorization")) {
				http.Error(w, "ruler generation stamp requires the ruler writer role", http.StatusForbidden)
			} else {
				w.Header().Set("WWW-Authenticate", "Bearer")
				http.Error(w, "invalid bearer token", http.StatusUnauthorized)
			}
			return nil, false
		}
		return nil, true
	}
	if len(values) == 1 {
		stamp, err := rulergen.Parse(values[0])
		if err == nil {
			return &stamp, true
		}
	}
	http.Error(w, rulergen.ErrStamp.Error(), http.StatusBadRequest)
	return nil, false
}

func (rcv *Receiver) writeRuler(w http.ResponseWriter, r *http.Request, stamp rulergen.Stamp, body []byte, collector writeSeriesCollector) {
	if stamp.Batch == 0 && len(body) != 0 {
		http.Error(w, "ruler generation activation requires an empty write", http.StatusBadRequest)
		return
	}
	collector.reserveFloats(body)
	err := decodeWrite(body, true, true, &collector.rule, collector.add)
	if errors.Is(err, errTypedWrite) {
		collector.batch, collector.rejected = nil, nil
		var aux publicprom.AuxiliaryBatch
		err = decodeTypedWriteV1(body, &collector, &aux, true)
		if err == nil && !aux.Empty() {
			err = errors.New("ruler generation writes accept only samples and histograms")
		}
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	// The receipt belongs to the decoded protobuf bytes, including any
	// samples that validation discarded. Compression is not part of it.
	rejected, err := rcv.rulerSink.AppendPrometheusRuler(r.Context(), collector.tenant,
		collector.batch, collector.now, stamp, sha256.Sum256(body), collector.rejected)
	switch {
	case errors.Is(rejected, rulergen.ErrStale), errors.Is(rejected, rulergen.ErrExpired), errors.Is(rejected, rulergen.ErrChanged), errors.Is(rejected, rulergen.ErrTick):
		if err == nil {
			http.Error(w, rejected.Error(), http.StatusConflict)
			return
		}
	}
	writeResult(w, r, nil, rejected, err)
}
