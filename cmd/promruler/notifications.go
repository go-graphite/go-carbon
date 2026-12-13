package main

import (
	"flag"
	"fmt"

	"github.com/go-graphite/go-carbon/internal/promruler/rulenotify"
)

type notificationFile string

func bindNotifications(flags *flag.FlagSet) *notificationFile {
	return (*notificationFile)(flags.String("notification-config", "", "YAML file with the tenant's Alertmanager destinations and HTTP settings"))
}

func (f notificationFile) load() (*rulenotify.Config, error) {
	if f == "" {
		return nil, nil
	}
	cfg, err := rulenotify.Load(string(f))
	if err != nil {
		return nil, fmt.Errorf("-notification-config: %w", err)
	}
	return &cfg, nil
}
