package alertsapi

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"

	"github.com/prometheus/alertmanager/types"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
)

const (
	PeerPath          = "/internal/alertmanager/replication/v1"
	PeerSignature     = "X-Alertmanager-Peer-Signature"
	MaxPeerBodyBytes  = 32 << 20
	MinPeerSecretSize = 32
)

type PeerKind string

const (
	PeerProbe    PeerKind = "probe"
	PeerSnapshot PeerKind = "snapshot"
	PeerAlerts   PeerKind = "alerts"
	PeerSilence  PeerKind = "silence"
	PeerNFLog    PeerKind = "nflog"
)

// PeerUpdate identifies the tenant and the ownership claim in the signed body.
// AlertVersion orders alert batches. The two native states have their own
// merge clocks and carry expiry records in their regular wire format.
type PeerUpdate struct {
	Tenant       string         `json:"tenant"`
	Owner        string         `json:"owner"`
	Generation   uint64         `json:"generation"`
	Kind         PeerKind       `json:"kind"`
	AlertVersion uint64         `json:"alertVersion,omitempty"`
	Alerts       []*types.Alert `json:"alerts,omitempty"`
	Silences     []byte         `json:"silences,omitempty"`
	NFLog        []byte         `json:"nflog,omitempty"`
}

func peerMAC(secret, body []byte) []byte {
	mac := hmac.New(sha256.New, secret)
	_, _ = io.WriteString(mac, PeerPath+"\n")
	_, _ = mac.Write(body)
	return mac.Sum(nil)
}

func SignPeerUpdate(secret, body []byte) string {
	return hex.EncodeToString(peerMAC(secret, body))
}

// PeerHandler belongs on a separate internal listener. It never uses the
// public tenant header, even if a gateway forwards that header.
func PeerHandler(secret []byte, apply func(context.Context, PeerUpdate) int) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != PeerPath {
			http.NotFound(w, req)
			return
		}
		if req.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		digest, err := hex.DecodeString(req.Header.Get(PeerSignature))
		if len(secret) < MinPeerSecretSize || err != nil || len(digest) != sha256.Size {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, req.Body, MaxPeerBodyBytes))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if !hmac.Equal(digest, peerMAC(secret, body)) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var update PeerUpdate
		if err := json.Unmarshal(body, &update); err != nil || !update.valid() {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(apply(req.Context(), update))
	})
}

func (u PeerUpdate) valid() bool {
	if alertstore.ValidateTenant(u.Tenant) != nil || u.Owner == "" || u.Generation == 0 {
		return false
	}
	switch u.Kind {
	case PeerProbe:
		return u.AlertVersion == 0 && len(u.Alerts) == 0 && len(u.Silences) == 0 && len(u.NFLog) == 0
	case PeerSnapshot, PeerAlerts:
		if u.Kind == PeerAlerts && (u.AlertVersion == 0 || len(u.Alerts) == 0 || len(u.Silences) != 0 || len(u.NFLog) != 0) {
			return false
		}
		for _, alert := range u.Alerts {
			if alert == nil || alert.UpdatedAt.IsZero() || alert.EndsAt.IsZero() || alert.Validate() != nil {
				return false
			}
		}
		return true
	case PeerSilence:
		return u.AlertVersion == 0 && len(u.Alerts) == 0 && len(u.Silences) != 0 && len(u.NFLog) == 0
	case PeerNFLog:
		return u.AlertVersion == 0 && len(u.Alerts) == 0 && len(u.Silences) == 0 && len(u.NFLog) != 0
	default:
		return false
	}
}
