package alertsapi

import (
	"errors"
	"fmt"
	htmltemplate "html/template"
	"maps"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	texttemplate "text/template"

	"github.com/prometheus/alertmanager/config"
	"github.com/prometheus/alertmanager/notify/discord"
	"github.com/prometheus/alertmanager/notify/msteams"
	"github.com/prometheus/alertmanager/notify/webhook"
	"github.com/prometheus/alertmanager/template"
	common "github.com/prometheus/common/config"
	"go.yaml.in/yaml/v3"
)

func validateDocument(document configDocument, limits Limits, id string) error {
	if document.YAML == "" {
		return errors.New("configuration provided is empty, if you'd like to remove your configuration please use the delete configuration endpoint")
	}
	parsed, err := parseConfig(document.YAML)
	if err != nil {
		return err
	}
	for _, name := range parsed.Templates {
		if err := checkTemplateName(name); err != nil {
			return err
		}
	}
	if limit := limits.TemplateCount; limit > 0 && len(document.Files) > limit {
		return fmt.Errorf("too many templates in the configuration: %d (limit: %d)", len(document.Files), limit)
	}
	names := slices.Sorted(maps.Keys(document.Files))
	if limit := limits.TemplateBytes; limit > 0 {
		for _, name := range names {
			if size := len(document.Files[name]); size > limit {
				return fmt.Errorf("template %s is too big: %d bytes (limit: %d bytes)", name, size, limit)
			}
		}
	}
	for _, name := range names {
		if err := checkTemplateName(name); err != nil {
			return err
		}
	}
	return validateTemplates(document.Files, names, id)
}

func parseConfig(raw string) (*config.Config, error) {
	if err := rejectNewConfigFields(raw); err != nil {
		return nil, err
	}
	parsed, err := config.Load(raw)
	if err != nil {
		return nil, err
	}
	if err := fileRestrictions(reflect.ValueOf(parsed)); err != nil {
		return nil, err
	}
	return parsed, nil
}

// Mimir 3.0.1 rejects these upstream-only config sections. Reject them before
// the upstream parser processes their contents so the error keeps its YAML line.
func rejectNewConfigFields(raw string) error {
	var document yaml.Node
	if err := yaml.Unmarshal([]byte(raw), &document); err != nil || len(document.Content) == 0 {
		return nil // Let config.Load produce the parser's syntax error.
	}
	root := document.Content[0]
	if root.Kind != yaml.MappingNode {
		return nil
	}
	var messages []string
	for i := 0; i < len(root.Content); i += 2 {
		key := root.Content[i]
		switch key.Value {
		case "tracing", "event_recorder":
			messages = append(messages, fmt.Sprintf("  line %d: field %s not found in type config.plain", key.Line, key.Value))
		}
	}
	if len(messages) == 0 {
		return nil
	}
	return errors.New("yaml: unmarshal errors:\n" + strings.Join(messages, "\n"))
}

func checkTemplateName(name string) error {
	if path.Base(name) != name {
		return fmt.Errorf("invalid template name %q: the template name cannot contain any path", name)
	}
	return nil
}

func validateTemplates(files map[string]string, names []string, id string) error {
	var paths []string
	if len(names) != 0 {
		dir, err := os.MkdirTemp("", "alertstore-templates-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		for _, name := range names {
			switch name {
			case ".":
				return fmt.Errorf("invalid template name %q", name)
			case "..":
				return fmt.Errorf("invalid template name %q: the template filepath is escaping the per-tenant local directory", name)
			}
			filename := filepath.Join(dir, name)
			if err := os.WriteFile(filename, []byte(files[name]), 0600); err != nil {
				return fmt.Errorf("unable to store template file '%s'", name)
			}
			paths = append(paths, filename)
		}
	}
	_, err := template.FromGlobs(paths, syntaxFunctions(id))
	return err
}

// The config API only parses templates. The runtime supplies the implementations
// of these Mimir-specific functions when it renders a notification.
func syntaxFunctions(id string) template.Option {
	return func(text *texttemplate.Template, html *htmltemplate.Template) {
		funcs := texttemplate.FuncMap{
			"tenantID":              func() string { return id },
			"grafanaExploreURL":     func(string, string, string, string, string) string { return "" },
			"queryFromGeneratorURL": func(string) string { return "" },
		}
		text.Funcs(funcs)
		html.Funcs(funcs)
	}
}

const (
	passwordFile = "setting smtp_auth_password_file, password_file, bearer_token_file, auth_password_file or credentials_file is not allowed"
	webhookFile  = "setting Webhook url_file is not allowed"
	slackFile    = "setting Slack api_url_file or global slack_api_url_file is not allowed"
	opsGenieFile = "setting OpsGenie api_key_file or global opsgenie_api_key_file is not allowed"
	victorFile   = "setting VictorOps api_key_file or global victorops_api_key_file is not allowed"
	tlsMaterial  = "setting TLS ca_file, cert_file, key_file, ca, cert or key is not allowed"
)

type restriction struct {
	field string
	error string
}

// Typed rules apply after upstream validation, including to HTTP settings
// inherited from the global config by a receiver.
var restrictedFields = map[reflect.Type][]restriction{
	reflect.TypeFor[config.GlobalConfig](): {
		{"SlackAPIURLFile", slackFile}, {"OpsGenieAPIKeyFile", opsGenieFile},
		{"SMTPAuthPasswordFile", passwordFile}, {"VictorOpsAPIKeyFile", victorFile},
	},
	reflect.TypeFor[common.TLSConfig](): {
		{"CAFile", tlsMaterial}, {"CertFile", tlsMaterial}, {"KeyFile", tlsMaterial},
		{"CA", tlsMaterial}, {"Cert", tlsMaterial}, {"Key", tlsMaterial},
	},
	reflect.TypeFor[discord.DiscordConfig]():  {{"WebhookURLFile", webhookFile}},
	reflect.TypeFor[config.EmailConfig]():     {{"AuthPasswordFile", passwordFile}},
	reflect.TypeFor[config.SlackConfig]():     {{"APIURLFile", slackFile}},
	reflect.TypeFor[config.OpsGenieConfig]():  {{"APIKeyFile", opsGenieFile}},
	reflect.TypeFor[config.VictorOpsConfig](): {{"APIKeyFile", victorFile}},
	reflect.TypeFor[config.PagerdutyConfig](): {
		{"ServiceKeyFile", "setting PagerDuty service_key_file is not allowed"},
		{"RoutingKeyFile", "setting PagerDuty routing_key_file is not allowed"},
	},
	reflect.TypeFor[config.PushoverConfig](): {
		{"UserKeyFile", "setting Pushover user_key_file is not allowed"},
		{"TokenFile", "setting Pushover token_file is not allowed"},
	},
	reflect.TypeFor[msteams.MSTeamsConfig]():  {{"WebhookURLFile", webhookFile}},
	reflect.TypeFor[config.MSTeamsV2Config](): {{"WebhookURLFile", webhookFile}},
	reflect.TypeFor[config.TelegramConfig]():  {{"BotTokenFile", "setting Telegram bot_token_file is not allowed"}},
	reflect.TypeFor[webhook.WebhookConfig]():  {{"URLFile", webhookFile}},
}

func fileRestrictions(value reflect.Value) error {
	switch value.Kind() {
	case reflect.Pointer, reflect.Interface:
		return fileRestrictions(value.Elem())
	case reflect.Struct:
		if value.Type() == reflect.TypeFor[common.HTTPClientConfig]() {
			return httpRestrictions(value.Interface().(common.HTTPClientConfig))
		}
		for _, rule := range restrictedFields[value.Type()] {
			if field := value.FieldByName(rule.field); field.IsValid() && !field.IsZero() {
				return errors.New(rule.error)
			}
		}
		for i := 0; i < value.NumField(); i++ {
			if child := value.Field(i); child.CanInterface() {
				tag, _, _ := strings.Cut(value.Type().Field(i).Tag.Get("yaml"), ",")
				if strings.HasSuffix(tag, "_file") && !child.IsZero() {
					return fmt.Errorf("setting %s is not allowed", tag)
				}
				if err := fileRestrictions(child); err != nil {
					return err
				}
			}
		}
	case reflect.Array, reflect.Slice:
		for i := 0; i < value.Len(); i++ {
			if err := fileRestrictions(value.Index(i)); err != nil {
				return err
			}
		}
	}
	return nil
}

func httpRestrictions(cfg common.HTTPClientConfig) error {
	if cfg.BearerTokenFile != "" ||
		(cfg.BasicAuth != nil && (cfg.BasicAuth.PasswordFile != "" || cfg.BasicAuth.UsernameFile != "")) ||
		(cfg.Authorization != nil && cfg.Authorization.CredentialsFile != "") {
		return errors.New(passwordFile)
	}
	if cfg.HTTPHeaders != nil {
		for _, header := range cfg.HTTPHeaders.Headers {
			if len(header.Files) != 0 {
				return errors.New("setting header files is not allowed")
			}
		}
	}
	if oauth := cfg.OAuth2; oauth != nil {
		switch {
		case oauth.ClientSecretFile != "":
			return errors.New("setting OAuth2 client_secret_file is not allowed")
		case oauth.ProxyURL.URL != nil:
			return errors.New("setting proxy_url is not allowed")
		case oauth.ProxyFromEnvironment:
			return errors.New("setting proxy_from_environment is not allowed")
		}
	}
	if err := fileRestrictions(reflect.ValueOf(cfg.TLSConfig)); err != nil {
		return err
	}
	if cfg.OAuth2 != nil {
		return fileRestrictions(reflect.ValueOf(cfg.OAuth2.TLSConfig))
	}
	return nil
}
