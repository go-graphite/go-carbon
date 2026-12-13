package ruler

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"

	"github.com/go-graphite/go-carbon/internal/promruler/rulenotify"
	"github.com/go-graphite/go-carbon/internal/promruler/rulesapi"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

type sentAlert struct {
	Labels, Annotations map[string]string
	StartsAt, EndsAt    time.Time
}

func TestNotificationsFollowRuleLifecycle(t *testing.T) {
	const interval = 10 * time.Second
	begin := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	var present, failed atomic.Bool
	present.Store(true)
	failed.Store(true)
	receiver, received := notificationReceiver(t, &failed)
	e := notifyingEvaluator(t, receiver.URL, "", &present, interval)
	key := rulestore.Key{Tenant: testTenant, Namespace: "notify", Group: "lifecycle"}
	group := rulestore.Group{Interval: interval, Rules: []rulestore.Rule{{
		Alert: "Probe", Expr: "up", For: interval, KeepFiringFor: interval,
		Annotations: []rulestore.Label{{Name: "summary", Value: "before"}},
	}}}
	put(t, e, key, group)
	refresh(t, e)
	w := find(t, e, key)
	e.evaluateTick(t.Context(), w, begin) // pending
	firing := begin.Add(interval)
	e.evaluateTick(t.Context(), w, firing) // receiver returns 503 on the first attempt
	first := awaitAlert(t, received)
	if !first.StartsAt.Equal(firing) || !first.EndsAt.Equal(firing.Add(10*interval)) {
		t.Fatalf("first notification = %+v", first)
	}

	e.evaluateTick(t.Context(), w, begin.Add(2*interval))
	group.Rules[0].Annotations[0].Value = "edited by {{ $labels.instance }}"
	put(t, e, key, group)
	refresh(t, e)
	w = find(t, e, key)
	e.evaluateTick(t.Context(), w, begin.Add(3*interval)) // exactly at resend threshold
	resend := begin.Add(4 * interval)
	e.evaluateTick(t.Context(), w, resend)
	got := awaitAlert(t, received)
	if !got.StartsAt.Equal(first.StartsAt) || !got.EndsAt.Equal(resend.Add(10*interval)) ||
		got.Annotations["summary"] != "edited by node" {
		t.Fatalf("edited resend = %+v", got)
	}

	present.Store(false)
	e.evaluateTick(t.Context(), w, begin.Add(5*interval)) // keep_firing_for
	resolved := begin.Add(6 * interval)
	e.evaluateTick(t.Context(), w, resolved)
	got = awaitAlert(t, received)
	if !got.StartsAt.Equal(first.StartsAt) || !got.EndsAt.Equal(resolved) {
		t.Fatalf("resolution = %+v", got)
	}
	if err := e.opts.Store.Delete(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	refresh(t, e)
	e.Close()
	assertNoNotifications(t, received)
}

func TestNotificationRestartAtResendTick(t *testing.T) {
	const interval = 10 * time.Second
	begin := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	var present, failed, persisted atomic.Bool
	present.Store(true)
	receiver, received := notificationReceiver(t, &failed)
	reader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if parsedRead(t, req) == nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		result := &prompb.QueryResult{}
		if persisted.Load() {
			result.Timeseries = []*prompb.TimeSeries{{
				Labels: prompb.FromLabels(labels.FromStrings("__name__", "ALERTS_FOR_STATE",
					"alertname", "Probe", "instance", "node"), nil),
				Samples: []prompb.Sample{savedState(begin.Add(2*interval), begin)},
			}}
		}
		wire, err := (&prompb.ReadResponse{Results: []*prompb.QueryResult{result}}).Marshal()
		if err != nil {
			t.Error(err)
			return
		}
		_, _ = w.Write(snappy.Encode(nil, wire))
	}))
	defer reader.Close()
	key := rulestore.Key{Tenant: testTenant, Namespace: "notify", Group: "restart"}
	group := rulestore.Group{Interval: interval, Rules: []rulestore.Rule{{Alert: "Probe", Expr: "up", For: 2 * interval}}}
	newReplica := func() (*Evaluator, *worker) {
		e := notifyingEvaluator(t, receiver.URL, reader.URL, &present, interval)
		put(t, e, key, group)
		refresh(t, e)
		return e, find(t, e, key)
	}
	first, worker := newReplica()
	first.now = func() time.Time { return begin.Add(interval) }
	for i := 0; i <= 2; i++ {
		first.evaluateTick(t.Context(), worker, begin.Add(time.Duration(i)*interval))
	}
	sent := awaitAlert(t, received)
	if !sent.StartsAt.Equal(begin.Add(2 * interval)) {
		t.Fatalf("initial firing = %+v", sent)
	}
	first.Close()
	assertNoNotifications(t, received)

	persisted.Store(true)
	restarted, worker := newReplica()
	restarted.now = func() time.Time { return begin.Add(4 * interval) }
	restarted.evaluateTick(t.Context(), worker, begin.Add(3*interval))
	restarted.evaluateTick(t.Context(), worker, begin.Add(4*interval))
	assertNoNotifications(t, received)
	resend := begin.Add(5 * interval)
	restarted.evaluateTick(t.Context(), worker, resend)
	got := awaitAlert(t, received)
	if !got.StartsAt.Equal(resend) || got.Labels["instance"] != sent.Labels["instance"] {
		t.Fatalf("resumed firing = %+v", got)
	}
	assertRuntimeAlert(t, restarted, "firing", begin)
	restarted.Close()
	assertNoNotifications(t, received)
}

func notificationReceiver(t *testing.T, failed *atomic.Bool) (*httptest.Server, <-chan sentAlert) {
	t.Helper()
	out := make(chan sentAlert, 16)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Header.Get(rulesapi.TenantHeader) != testTenant || req.URL.Path != "/api/v2/alerts" {
			t.Errorf("unexpected notification request: %s %v", req.URL.Path, req.Header)
		}
		var payload []sentAlert
		if err := json.NewDecoder(req.Body).Decode(&payload); err != nil || len(payload) != 1 {
			t.Errorf("notification payload: %+v, %v", payload, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		out <- payload[0]
		if failed.Swap(false) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(receiver.Close)
	return receiver, out
}

func notifyingEvaluator(t *testing.T, destination, read string, present *atomic.Bool, interval time.Duration) *Evaluator {
	t.Helper()
	input := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		result := "[]"
		if present.Load() {
			result = `[{"metric":{"__name__":"up","instance":"node"},"value":[5,"1"]}]`
		}
		fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":%s}}`, result)
	})
	write := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	configuration := filepath.Join(t.TempDir(), "notify.yaml")
	if err := os.WriteFile(configuration, []byte("alertmanager_url: "+destination+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := rulenotify.Load(configuration)
	if err != nil {
		t.Fatal(err)
	}
	return newTestEvaluatorWithOptions(t, input, write, func(o *Options) {
		o.Notification, o.ReadURL = &cfg, read
		o.ResendDelay, o.ForGracePeriod, o.ForOutageTolerance = 2*interval, interval, time.Hour
		o.QueryOffset = 0
	})
}

func awaitAlert(t *testing.T, received <-chan sentAlert) sentAlert {
	t.Helper()
	select {
	case a := <-received:
		return a
	case <-time.After(2 * time.Second):
		t.Fatal("notification not received")
		return sentAlert{}
	}
}

func assertNoNotifications(t *testing.T, received <-chan sentAlert) {
	t.Helper()
	select {
	case a := <-received:
		t.Fatalf("unexpected notification: %+v", a)
	default:
	}
}
