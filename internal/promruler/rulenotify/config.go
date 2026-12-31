package rulenotify

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	commonconfig "github.com/prometheus/common/config"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/config"
	"go.yaml.in/yaml/v2"
)

// Config is the effective notification configuration for one rule owner.
type Config struct {
	AlertmanagerURL string                      `yaml:"alertmanager_url"`
	ExternalURL     string                      `yaml:"external_url"`
	RefreshInterval time.Duration               `yaml:"alertmanager_refresh_interval"`
	Timeout         time.Duration               `yaml:"notification_timeout"`
	QueueCapacity   int                         `yaml:"notification_queue_capacity"`
	MaxBatchSize    int                         `yaml:"max_notification_batch_size"`
	BasicAuth       *commonconfig.BasicAuth     `yaml:"basic_auth"`
	Authorization   *commonconfig.Authorization `yaml:"authorization"`
	BearerTokenFile string                      `yaml:"bearer_token_file"`
	TLS             commonconfig.TLSConfig      `yaml:"tls_config"`

	dir string
}

func defaults() Config {
	return Config{
		RefreshInterval: time.Minute,
		Timeout:         10 * time.Second,
		QueueCapacity:   10_000,
		MaxBatchSize:    256,
	}
}

// Load reads strict YAML. Relative credential and TLS filenames are relative
// to the configuration file.
func Load(filename string) (Config, error) {
	cfg := defaults()
	data, err := os.ReadFile(filename)
	if err != nil {
		return cfg, err
	}
	// The YAML decoder can embed secret values in type and unknown-key errors.
	if err := yaml.UnmarshalStrict(data, &cfg); err != nil {
		return cfg, errors.New("invalid notification YAML or unsupported field")
	}
	cfg.dir = filepath.Dir(filename)
	return cfg, nil
}

func (cfg Config) prepare() (*url.URL, *config.Config, []target, error) {
	if cfg.QueueCapacity <= 0 || cfg.MaxBatchSize <= 0 || cfg.Timeout <= 0 || cfg.RefreshInterval <= 0 {
		return nil, nil, nil, errors.New("notification queue, batch size, timeout and refresh interval must be positive")
	}
	if strings.TrimSpace(cfg.AlertmanagerURL) == "" {
		return nil, nil, nil, errors.New("notification config requires alertmanager_url")
	}
	external, err := url.Parse(cfg.ExternalURL)
	if err != nil || (cfg.ExternalURL != "" && (!httpURL(external) || external.User != nil)) {
		return nil, nil, nil, errors.New("external_url must be empty or an absolute HTTP(S) URL without credentials, query or fragment")
	}
	external.Path = strings.TrimRight(external.Path, "/")
	external.RawPath = strings.TrimRight(external.RawPath, "/")

	prom := &config.Config{}
	var targets []target
	seen := make(map[string]bool)
	for i, raw := range strings.Split(cfg.AlertmanagerURL, ",") {
		t, am, err := cfg.receiver(strings.TrimSpace(raw))
		if err != nil {
			return nil, nil, nil, fmt.Errorf("alertmanager_url entry %d: %w", i+1, err)
		}
		key := t.mode + " " + am.Scheme + " " + t.address + " " + am.PathPrefix
		if seen[key] {
			return nil, nil, nil, fmt.Errorf("alertmanager_url entry %d duplicates a destination", i+1)
		}
		seen[key] = true
		prom.AlertingConfig.AlertmanagerConfigs = append(prom.AlertingConfig.AlertmanagerConfigs, am)
		targets = append(targets, t)
	}
	return external, prom, targets, nil
}

func (cfg Config) receiver(raw string) (target, *config.AlertmanagerConfig, error) {
	var t target
	for _, mode := range []string{"dns", "dnssrv", "dnssrvnoa"} {
		if address, ok := strings.CutPrefix(raw, mode+"+"); ok {
			t.mode, raw = mode, address
			break
		}
	}
	u, err := url.Parse(raw)
	if err != nil || !httpURL(u) || u.User != nil {
		return t, nil, errors.New("expected an absolute HTTP(S) URL without credentials, query or fragment")
	}
	if port := u.Port(); port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n <= 0 || n > 65535 {
			return t, nil, errors.New("invalid Alertmanager port")
		}
	}
	if t.mode == "dns" && u.Port() == "" {
		return t, nil, errors.New("dns+ requires an explicit port")
	}
	t.address, t.host, t.port = u.Host, u.Hostname(), u.Port()

	client := commonconfig.HTTPClientConfig{
		BasicAuth: cfg.BasicAuth, Authorization: cfg.Authorization,
		BearerTokenFile: cfg.BearerTokenFile, TLSConfig: cfg.TLS,
	}
	// SetDirectory and Validate mutate the client and may normalize credentials.
	if client.BasicAuth != nil {
		auth := *client.BasicAuth
		client.BasicAuth = &auth
	}
	if client.Authorization != nil {
		auth := *client.Authorization
		client.Authorization = &auth
	}
	client.SetDirectory(cfg.dir)
	if err := client.Validate(); err != nil {
		return t, nil, fmt.Errorf("invalid HTTP authentication: %w", err)
	}
	if t.mode == "dns" && u.Scheme == "https" && client.TLSConfig.ServerName == "" {
		client.TLSConfig.ServerName = t.host
	}

	return t, &config.AlertmanagerConfig{
		Scheme: u.Scheme, PathPrefix: u.Path, Timeout: model.Duration(cfg.Timeout),
		APIVersion: config.AlertmanagerAPIVersionV2, HTTPClientConfig: client,
	}, nil
}

func httpURL(u *url.URL) bool {
	return u.Hostname() != "" && (u.Scheme == "http" || u.Scheme == "https") &&
		u.RawQuery == "" && !u.ForceQuery && u.Fragment == ""
}
