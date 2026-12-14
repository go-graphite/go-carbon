package amruntime

import (
	"encoding/json"
	"fmt"
	"html/template"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type operatorRingView struct {
	Shards []operatorRingShard `json:"shards"`
	Now    time.Time           `json:"now"`
}

type operatorRingShard struct {
	ID           string    `json:"id"`
	State        string    `json:"state"`
	Address      string    `json:"address"`
	Timestamp    time.Time `json:"timestamp"`
	Registered   time.Time `json:"registered_timestamp"`
	ReadOnly     bool      `json:"read_only"`
	ReadOnlyFrom time.Time `json:"read_only_updated_timestamp"`
	Zone         string    `json:"zone"`
	Tokens       []uint32  `json:"tokens"`
}

const operatorRingStartingPage = `<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
    <title>Alertmanager Ring</title>
</head>
<body>
<h1>Alertmanager Ring</h1>
<p>Alertmanager is not running yet.</p>
</body>
</html>`

var operatorRingPage = template.Must(template.New("ring").Parse(`<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
    <title>Ring Status</title>
</head>
<body>
<h1>Ring Status</h1>
<p>Current time: {{.Now}}</p>
<table width="100%" border="1">
    <thead><tr><th>Instance ID</th><th>State</th><th>Last observed</th></tr></thead>
    <tbody>
    {{range .Shards}}<tr><td>{{.ID}}</td><td>{{.State}}</td><td>{{if not .Timestamp.IsZero}}{{.Timestamp.Format "2006-01-02T15:04:05Z07:00"}}{{end}}</td></tr>
    {{end}}</tbody>
</table>
</body>
</html>
`))

func (r *Runtime) operatorRing(w http.ResponseWriter, req *http.Request) {
	phase := r.operator.phase.Load()
	if phase == operatorStarting || phase == operatorStopping {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = fmt.Fprint(w, operatorRingStartingPage)
		return
	}
	view := r.operatorReplicas(phase)
	if strings.Contains(req.Header.Get("Accept"), "application/json") {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(view)
		return
	}
	w.Header().Set("Content-Type", "text/html")
	_ = operatorRingPage.Execute(w, view)
}

// There is no token ring in the runtime. These are local reconciliation and
// configured peer acknowledgements. Peer URLs and ownership IDs stay private.
func (r *Runtime) operatorReplicas(phase uint32) operatorRingView {
	now := r.now()
	state := "ACTIVE"
	if phase == operatorDegraded {
		state = "UNHEALTHY"
	}
	view := operatorRingView{
		Now: now,
		Shards: []operatorRingShard{{
			ID: "local", State: state, Registered: r.operator.started.UTC(),
			Timestamp: operatorTime(r.operator.reconciledAt.Load()), Tokens: []uint32{},
		}},
	}
	if r.replication == nil {
		return view
	}
	for i, peer := range r.replication.peers {
		seen := operatorTime(peer.operatorAck.Load())
		state := "UNKNOWN"
		if !seen.IsZero() {
			state = "UNHEALTHY"
			if now.Sub(seen) <= 3*peerProbeEvery+peerRequestLimit {
				state = "ACTIVE"
			}
		}
		view.Shards = append(view.Shards, operatorRingShard{
			ID: "peer-" + strconv.Itoa(i+1), State: state, Timestamp: seen, Tokens: []uint32{},
		})
	}
	return view
}

func operatorTime(nanos int64) time.Time {
	if nanos == 0 {
		return time.Time{}
	}
	return time.Unix(0, nanos).UTC()
}
