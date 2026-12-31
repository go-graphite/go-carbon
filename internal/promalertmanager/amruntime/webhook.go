package amruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"

	"github.com/prometheus/alertmanager/notify"
	"github.com/prometheus/alertmanager/notify/webhook"
	"github.com/prometheus/alertmanager/template"
	"github.com/prometheus/alertmanager/types"
	common "github.com/prometheus/common/config"
)

// The stock webhook message adds notification_reason. Use the same message
// and notification stages with the Mimir 3.0.1 wire shape for default payloads.
// Custom payloads use the upstream renderer directly.
func newShadowWebhook(cfg *webhook.WebhookConfig, tpl *template.Template, logger *slog.Logger, opts ...common.HTTPClientOption) (notify.Notifier, error) {
	if cfg.Payload != nil {
		return webhook.New(cfg, tpl, logger, opts...)
	}
	httpClient, err := notify.NewClientWithTracing(*cfg.HTTPConfig, "webhook", opts...)
	if err != nil {
		return nil, err
	}
	return &shadowWebhook{cfg: cfg, template: tpl, logger: logger, client: httpClient}, nil
}

type shadowWebhook struct {
	cfg      *webhook.WebhookConfig
	template *template.Template
	logger   *slog.Logger
	client   *http.Client
	retrier  notify.Retrier
}

func (n *shadowWebhook) Notify(ctx context.Context, alerts ...*types.Alert) (bool, error) {
	total := uint64(len(alerts))
	if maxAlerts := n.cfg.MaxAlerts; maxAlerts != 0 && total > maxAlerts {
		alerts = alerts[:maxAlerts]
	}
	group, err := notify.ExtractGroupKey(ctx)
	if err != nil {
		return false, err
	}
	data := notify.GetTemplateData(ctx, n.template, alerts, n.logger)
	payload := struct {
		webhook.Message
		NotificationReason *string `json:"notification_reason,omitempty"`
	}{Message: webhook.Message{
		Data: data, Version: "4", GroupKey: group.String(),
		TruncatedAlerts: total - uint64(len(alerts)),
	}}
	var body bytes.Buffer
	if err := json.NewEncoder(&body).Encode(payload); err != nil {
		return false, err
	}

	var templateErr error
	endpoint := notify.TmplText(n.template, data, &templateErr)(string(n.cfg.URL))
	if templateErr != nil {
		return false, fmt.Errorf("render webhook URL: %w", templateErr)
	}
	if n.cfg.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, n.cfg.Timeout)
		defer cancel()
	}
	response, err := notify.PostJSON(ctx, n.client, endpoint, &body)
	if err != nil {
		return true, notify.RedactURL(err)
	}
	defer response.Body.Close()
	defer io.Copy(io.Discard, response.Body)
	retry, err := n.retrier.Check(response.StatusCode, response.Body)
	if err != nil {
		err = notify.NewErrorWithReason(notify.GetFailureReasonFromStatusCode(response.StatusCode), err)
	}
	return retry, err
}
