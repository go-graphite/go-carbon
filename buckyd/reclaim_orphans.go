package buckyd

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
)

// reclaimOrphans shares the root read/update ACL of other maintenance APIs.
// A request runs one bounded step; the daemon owns the DB and durable cursor.
func (s *Service) reclaimOrphans(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		w.Header().Set("Allow", "GET, POST")
		writeError(w, errors.New("GET or POST required"), 405)
		return
	}
	var req struct {
		Action  string
		Options *chunkstore.OnlineReclaimOptions
		Rate    *chunkstore.OnlineReclaimRateOptions
	}
	if r.Method == http.MethodPost {
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			writeError(w, err, 400)
			return
		}
		if (req.Action == "resume" || req.Action == "set-rate") && req.Options != nil {
			writeError(w, errors.New("resume/set-rate accept only Rate limits; Options, fence and mode are immutable"), 400)
			return
		}
		if req.Rate != nil && req.Action != "resume" && req.Action != "set-rate" {
			writeError(w, errors.New("Rate requires resume or set-rate"), 400)
			return
		}
	}
	// Serialize authorization and job transition; cancel can interrupt a step.
	if r.Method == http.MethodPost && req.Action != "cancel" {
		s.reclaimMu.Lock()
		defer s.reclaimMu.Unlock()
	}
	// Always authorize the stored job as well as the request: a read token
	// must never advance or resume an apply job by omitting Options.Apply.
	op := "read"
	if r.Method == http.MethodPost {
		st, err := s.store.OnlineReclaimStatus()
		if err != nil {
			writeError(w, err, 500)
			return
		}
		if req.Action == "cancel" || (req.Options != nil && req.Options.Apply) || (req.Action != "start" && st.Options.Apply) {
			op = "update"
		}
	}
	if err := s.allowedRoot(op, r); err != nil {
		writeError(w, err, 403)
		return
	}
	s.copyMu.RLock()
	defer s.copyMu.RUnlock()
	if r.Method == http.MethodPost && s.StoreCopyActive() {
		writeError(w, errors.New("maintenance fenced by whole-store copy"), 409)
		return
	}
	var st chunkstore.OnlineReclaimStatus
	var err error
	if r.Method == http.MethodGet {
		st, err = s.store.OnlineReclaimStatus()
	} else {
		switch req.Action {
		case "start":
			var opt chunkstore.OnlineReclaimOptions
			if req.Options != nil {
				opt = *req.Options
			}
			st, err = s.store.StartOnlineReclaim(r.Context(), opt)
		case "step":
			st, err = s.store.OnlineReclaimStep(r.Context(), false)
		case "resume":
			if req.Rate != nil {
				st, err = s.store.SetOnlineReclaimRate(r.Context(), *req.Rate)
			}
			if err == nil {
				st, err = s.store.OnlineReclaimStep(r.Context(), true)
			}
		case "set-rate":
			if req.Rate == nil {
				writeError(w, errors.New("set-rate requires Rate limits"), 400)
				return
			}
			st, err = s.store.SetOnlineReclaimRate(r.Context(), *req.Rate)
		case "cancel":
			st, err = s.store.CancelOnlineReclaim()
		default:
			writeError(w, errors.New("action must be start, step, resume, set-rate or cancel"), 400)
			return
		}
	}
	if err != nil {
		writeError(w, err, 409)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(st)
}
