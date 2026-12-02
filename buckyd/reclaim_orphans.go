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
		Options chunkstore.OnlineReclaimOptions
	}
	if r.Method == http.MethodPost {
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16<<10))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			writeError(w, err, 400)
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
		if req.Action == "cancel" || req.Options.Apply || (req.Action != "start" && st.Options.Apply) {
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
			st, err = s.store.StartOnlineReclaim(r.Context(), req.Options)
		case "step":
			st, err = s.store.OnlineReclaimStep(r.Context(), false)
		case "resume":
			st, err = s.store.OnlineReclaimStep(r.Context(), true)
		case "cancel":
			st, err = s.store.CancelOnlineReclaim()
		default:
			writeError(w, errors.New("action must be start, step, resume or cancel"), 400)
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
