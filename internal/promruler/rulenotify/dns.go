package rulenotify

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/discovery/targetgroup"
)

type target struct {
	mode, address, host, port string
}

type resolver interface {
	LookupIPAddr(context.Context, string) ([]net.IPAddr, error)
	LookupSRV(context.Context, string, string, string) (string, []*net.SRV, error)
}

func (t target) resolve(ctx context.Context, r resolver) ([]string, error) {
	if t.mode == "dns" {
		return lookupIP(ctx, r, t.host, t.port)
	}

	_, records, err := r.LookupSRV(ctx, "", "", t.host)
	if err != nil && !dnsNotFound(err) {
		return nil, err
	}
	var addresses []string
	for _, record := range records {
		if record.Target == "." {
			continue // RFC 2782 explicitly marks the service unavailable.
		}
		port := t.port
		if port == "" {
			port = strconv.Itoa(int(record.Port))
		}
		if t.mode == "dnssrvnoa" {
			addresses = append(addresses, net.JoinHostPort(record.Target, port))
			continue
		}
		resolved, err := lookupIP(ctx, r, record.Target, port)
		if err != nil {
			return nil, err
		}
		addresses = append(addresses, resolved...)
	}
	return addresses, nil
}

func lookupIP(ctx context.Context, r resolver, host, port string) ([]string, error) {
	ips, err := r.LookupIPAddr(ctx, host)
	if err != nil && !dnsNotFound(err) {
		return nil, err
	}
	addresses := make([]string, 0, len(ips))
	for _, ip := range ips {
		addresses = append(addresses, net.JoinHostPort(ip.String(), port))
	}
	return addresses, nil
}

func dnsNotFound(err error) bool {
	var dnsErr *net.DNSError
	return errors.As(err, &dnsErr) && dnsErr.IsNotFound
}

type targetUpdate = map[string][]*targetgroup.Group

func targetGroups(addresses ...string) []*targetgroup.Group {
	group := &targetgroup.Group{Targets: make([]model.LabelSet, 0, len(addresses))}
	for _, addr := range addresses {
		group.Targets = append(group.Targets, model.LabelSet{model.AddressLabel: model.LabelValue(addr)})
	}
	return []*targetgroup.Group{group}
}

func staticTargets(targets []target) targetUpdate {
	initial := make(targetUpdate)
	for i, t := range targets {
		if t.mode == "" {
			initial[fmt.Sprintf("config-%d", i)] = targetGroups(t.address)
		}
	}
	return initial
}

// DNS snapshots replace only the sets that resolved successfully. NXDOMAIN
// clears the set. Transport failures preserve its last known endpoints.
func dnsTargets(ctx context.Context, targets []target, r resolver, timeout time.Duration, logger *slog.Logger) targetUpdate {
	update := make(targetUpdate)
	for i, t := range targets {
		if t.mode == "" || ctx.Err() != nil {
			continue
		}
		lookup, cancel := context.WithTimeout(ctx, timeout)
		addresses, err := t.resolve(lookup, r)
		cancel()
		if err != nil {
			logger.Warn("refresh Alertmanager DNS targets", "host", t.host, "err", err)
			continue
		}
		update[fmt.Sprintf("config-%d", i)] = targetGroups(addresses...)
	}
	return update
}
