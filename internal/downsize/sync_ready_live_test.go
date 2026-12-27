package downsize

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"testing"

	protov3 "github.com/go-graphite/protocol/carbonapi_v3_pb"
)

func TestSyncLivePoliciesMissingNames(t *testing.T) {
	const source = "http://source:4242"
	const literal = "metric.*?[ab]{x,y}"
	type lookup struct {
		request, found []string
		status         int
	}
	for _, tc := range []struct {
		name    string
		names   []string
		lookups []lookup
		want    []string
		wantErr string
	}{
		{
			name:  "expired",
			names: []string{"expired", "kept", "already-absent"},
			lookups: []lookup{
				{[]string{"expired", "kept", "already-absent"}, []string{"expired", "kept"}, http.StatusOK},
				{[]string{"expired", "kept"}, []string{"kept"}, http.StatusOK},
				{[]string{"expired"}, nil, http.StatusOK},
			},
			want: []string{"kept"},
		},
		{
			name:  "legacy 404",
			names: []string{"expired"},
			lookups: []lookup{
				{[]string{"expired"}, []string{"expired"}, http.StatusOK},
				{[]string{"expired"}, nil, http.StatusNotFound},
				{[]string{"expired"}, nil, http.StatusNotFound},
			},
		},
		{
			name:  "deduplicated literal names",
			names: []string{literal, literal},
			lookups: []lookup{
				{[]string{literal, literal}, []string{literal, literal}, http.StatusOK},
				{[]string{literal}, []string{literal}, http.StatusOK},
			},
			want: []string{literal},
		},
		{
			name:  "retry still present",
			names: []string{"kept", "retry"},
			lookups: []lookup{
				{[]string{"kept", "retry"}, []string{"kept", "retry"}, http.StatusOK},
				{[]string{"kept", "retry"}, []string{"kept"}, http.StatusOK},
				{[]string{"retry"}, []string{"retry"}, http.StatusOK},
				{[]string{"retry"}, []string{"retry"}, http.StatusOK},
			},
			want: []string{"kept", "retry"},
		},
		{
			name:  "persistent omission bounds diagnostic",
			names: []string{"a", "b", "c", "d"},
			lookups: []lookup{
				{[]string{"a", "b", "c", "d"}, []string{"a", "b", "c", "d"}, http.StatusOK},
				{[]string{"a", "b", "c", "d"}, nil, http.StatusOK},
				{[]string{"a", "b", "c", "d"}, []string{"a", "b", "c", "d"}, http.StatusOK},
				{[]string{"a", "b", "c", "d"}, nil, http.StatusOK},
			},
			wantErr: fmt.Sprintf("incomplete policy response from %s: missing %q", source, []string{"a", "b", "c"}),
		},
		{
			name:  "same count with unexpected name",
			names: []string{"present"},
			lookups: []lookup{
				{[]string{"present"}, []string{"present"}, http.StatusOK},
				{[]string{"present"}, []string{"unexpected"}, http.StatusOK},
			},
			wantErr: "unexpected policy name unexpected",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newSyncLiveBackend(syncLiveOptions{carbonPort: 8080})
			calls := 0
			b.client.Transport = syncInfoRoundTrip(func(r *http.Request) (*http.Response, error) {
				if calls >= len(tc.lookups) {
					t.Fatalf("unexpected request %d to %s", calls+1, r.URL)
				}
				step := tc.lookups[calls]
				calls++
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Fatal(err)
				}
				var req protov3.MultiGlobRequest
				if err := req.UnmarshalVT(body); err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(req.Metrics, step.request) {
					t.Fatalf("request %d names = %q, want %q", calls, req.Metrics, step.request)
				}
				var reply protov3.MultiMetricsInfoResponse
				for _, name := range step.found {
					reply.Metrics = append(reply.Metrics, &protov3.MetricsInfoResponse{
						Name: name, ConsolidationFunc: "Average", XFilesFactor: 0.5,
						Retentions: []*protov3.Retention{{SecondsPerPoint: 60, NumberOfPoints: 10000}},
					})
				}
				data, err := reply.MarshalVT()
				if err != nil {
					t.Fatal(err)
				}
				return &http.Response{StatusCode: step.status, Body: io.NopCloser(bytes.NewReader(data))}, nil
			})
			got, err := b.Policies(context.Background(), source, tc.names)
			if tc.wantErr != "" {
				if err == nil || err.Error() != tc.wantErr {
					t.Fatalf("Policies error = %v, want %q", err, tc.wantErr)
				}
			} else if err != nil {
				t.Fatalf("Policies: %v", err)
			}
			if calls != len(tc.lookups) || len(got) != len(tc.want) {
				t.Fatalf("Policies = %v after %d requests, want names %q after %d", got, calls, tc.want, len(tc.lookups))
			}
			for _, name := range tc.want {
				want := readyPolicy{Aggregation: "Average", XFilesFactor: 0.5, Archives: []syncArchive{{60, 10000}}}
				if policy, ok := got[name]; !ok || !readyPoliciesEqual(policy, want) {
					t.Errorf("Policies[%q] = %+v, want %+v", name, policy, want)
				}
			}
		})
	}
}
