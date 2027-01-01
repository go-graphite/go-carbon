package v2daemon

import (
	"fmt"
	"net/http"
	"net/url"
	"testing"

	"github.com/go-graphite/go-carbon/internal/s3store"
)

type retirementListTestClient func(*http.Request) (*http.Response, error)

func (f retirementListTestClient) Do(r *http.Request) (*http.Response, error) { return f(r) }

// Exercise the SDK's general-purpose bucket contract against loopback only.
func retirementListTestEndpoint(t *testing.T, cfg s3store.Config,
	hook func(*http.Request, func() (*http.Response, error)) (*http.Response, error),
) s3store.Config {
	t.Helper()
	endpoint, err := url.Parse(cfg.Endpoint)
	require(t, err)
	_, inProcess := cfg.HTTPClient.(compactReclaimTestClient)
	if !inProcess && endpoint.Hostname() != "127.0.0.1" {
		t.Fatalf("unexpected object fixture endpoint %q", endpoint.Host)
	}
	client := cfg.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	host := "s3." + cfg.Region + ".amazonaws.com"
	cfg.Endpoint = ""
	cfg.HTTPClient = retirementListTestClient(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != host {
			return nil, fmt.Errorf("unexpected S3 fixture host %q", r.URL.Host)
		}
		forward := func() (*http.Response, error) {
			call := r.Clone(r.Context())
			call.URL.Scheme, call.URL.Host = endpoint.Scheme, endpoint.Host
			return client.Do(call)
		}
		if hook != nil {
			return hook(r, forward)
		}
		return forward()
	})
	return cfg
}
