package alertsapi

import (
	"encoding/json"
	"errors"
	"fmt"
	htmltemplate "html/template"
	"net/url"
	texttemplate "text/template"

	"github.com/prometheus/alertmanager/template"
)

// RuntimeTemplateFunctions registers the Mimir Alertmanager template helpers.
func RuntimeTemplateFunctions(id string) template.Option {
	return func(text *texttemplate.Template, html *htmltemplate.Template) {
		functions := texttemplate.FuncMap{
			"tenantID":              func() string { return id },
			"grafanaExploreURL":     exploreURL,
			"queryFromGeneratorURL": generatorQuery,
		}
		text.Funcs(functions)
		html.Funcs(functions)
	}
}

func generatorQuery(generator string) (string, error) {
	u, err := url.Parse(generator)
	if err != nil {
		return "", fmt.Errorf("failed to parse generator URL: %w", err)
	}
	expressions := u.Query()["g0.expr"]
	if len(expressions) == 0 {
		return "", errors.New("query not found in the generator URL")
	}
	return expressions[0], nil
}

type exploreDatasource struct {
	Type string `json:"type"`
	UID  string `json:"uid"`
}

type exploreQuery struct {
	Datasource exploreDatasource `json:"datasource"`
	Expr       string            `json:"expr"`
	Instant    bool              `json:"instant"`
	Range      bool              `json:"range"`
	RefID      string            `json:"refId"`
}

type exploreRange struct {
	From string `json:"from"`
	To   string `json:"to"`
}

func exploreURL(base, datasource, from, to, expression string) (string, error) {
	parameters := struct {
		Range   exploreRange   `json:"range"`
		Queries []exploreQuery `json:"queries"`
	}{
		Range: exploreRange{From: from, To: to},
		Queries: []exploreQuery{{
			Datasource: exploreDatasource{Type: "prometheus", UID: datasource},
			Expr:       expression, Range: true, RefID: "A",
		}},
	}
	left, err := json.Marshal(parameters)
	if err != nil {
		return "", err
	}
	return base + "/explore?left=" + url.QueryEscape(string(left)), nil
}
