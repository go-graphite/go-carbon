package rulenotify

import (
	"net/url"
	"sync"

	dto "github.com/prometheus/client_model/go"
	"google.golang.org/protobuf/proto"
)

const (
	sentMetric   = "prometheus_notifications_sent_total"
	errorsMetric = "prometheus_notifications_errors_total"
)

type deliveryCount struct {
	sent, errors uint64
}

type deliveryCounters struct {
	mu       sync.Mutex
	byTarget map[string]deliveryCount
}

func (d *deliveryCounters) record(target string, posted int, failed bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	counts := d.byTarget[target]
	if failed {
		counts.errors += uint64(posted)
	} else {
		counts.sent += uint64(posted)
	}
	d.byTarget[target] = counts
}

func (d *deliveryCounters) retain(targets []*url.URL) {
	d.mu.Lock()
	defer d.mu.Unlock()
	active := make(map[string]deliveryCount, len(targets))
	for _, target := range targets {
		key := target.String()
		if counts, ok := d.byTarget[key]; ok {
			active[key] = counts
		}
	}
	d.byTarget = active
}

func (n *Tenant) gather() ([]*dto.MetricFamily, error) {
	families, err := n.metrics.Gather()
	if n.delivery == nil {
		return families, err
	}

	// The notifier counts the original batch after its HTTP callback returns.
	// Keep its metric descriptors and active series, but report the counts
	// observed at the POST boundary, after ownership filtering.
	n.delivery.mu.Lock()
	defer n.delivery.mu.Unlock()
	for _, family := range families {
		name := family.GetName()
		if name != sentMetric && name != errorsMetric {
			continue
		}
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetName() != "alertmanager" {
					continue
				}
				counts := n.delivery.byTarget[label.GetValue()]
				count := counts.sent
				if name == errorsMetric {
					count = counts.errors
				}
				metric.Counter.Value = proto.Float64(float64(count))
			}
		}
	}
	return families, err
}
