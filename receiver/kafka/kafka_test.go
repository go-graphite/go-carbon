package kafka

import "testing"

func TestStatCounters(t *testing.T) {
	for _, tc := range []struct {
		name         string
		asCounters   bool
		wantReceived float64
		wantErrors   float64
	}{
		{name: "interval"},
		{name: "cumulative", asCounters: true, wantReceived: 7, wantErrors: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rcv := &Kafka{statsAsCounters: tc.asCounters}
			rcv.metricsReceived.Add(7)
			rcv.errors.Add(2)

			check := func(wantReceived, wantErrors float64) {
				t.Helper()
				got := make(map[string]float64)
				rcv.Stat(func(name string, value float64) { got[name] = value })
				if len(got) != 2 || got["metricsReceived"] != wantReceived || got["errors"] != wantErrors {
					t.Fatalf("got stats %v, want metricsReceived=%g errors=%g", got, wantReceived, wantErrors)
				}
			}
			check(7, 2)
			check(tc.wantReceived, tc.wantErrors)
		})
	}
}
