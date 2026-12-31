package alertsapi

import (
	"encoding/json"
	"net/url"
	"testing"

	"github.com/prometheus/alertmanager/template"
)

func TestRuntimeTemplateFunctions(t *testing.T) {
	tmpl, err := template.FromGlobs(nil, RuntimeTemplateFunctions("my-tenant"))
	if err != nil {
		t.Fatal(err)
	}
	rendered, err := tmpl.ExecuteTextString(`{{ tenantID }} {{ queryFromGeneratorURL "http://example.test/graph?g0.expr=rate%28x%5B5m%5D%29" }}`, nil)
	if err != nil || rendered != "my-tenant rate(x[5m])" {
		t.Fatalf("template rendered %q: %v", rendered, err)
	}
	rendered, err = tmpl.ExecuteTextString(`{{ grafanaExploreURL "https://example.test" "uid" "now-1h" "now" "up" }}`, nil)
	if err != nil {
		t.Fatal(err)
	}
	explore, err := url.Parse(rendered)
	if err != nil {
		t.Fatal(err)
	}
	var params struct {
		Range   exploreRange
		Queries []exploreQuery
	}
	if err := json.Unmarshal([]byte(explore.Query().Get("left")), &params); err != nil {
		t.Fatal(err)
	}
	if explore.Path != "/explore" || params.Range != (exploreRange{From: "now-1h", To: "now"}) ||
		len(params.Queries) != 1 || params.Queries[0] != (exploreQuery{
		Datasource: exploreDatasource{Type: "prometheus", UID: "uid"}, Expr: "up", Range: true, RefID: "A",
	}) {
		t.Fatalf("unexpected Explore URL: %s", rendered)
	}
}
