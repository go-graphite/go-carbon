package carbon

import (
	"os"
	"path/filepath"
	"testing"
)

func TestGraphiteReadDisabledAtStartup(t *testing.T) {
	root := t.TempDir()
	missing := filepath.Join(root, "unopened")
	config := inputLogTestConfig(t, root, func(c *Config) {
		c.V2 = &v2Config{GraphitePath: missing, GraphiteListen: "invalid listener"}
		c.InputLog.Enabled = false
		c.Carbonserver.Enabled = true
		c.Carbonserver.Listen = "127.0.0.1:0"
	})
	app := startApp(t, config)
	defer app.Stop()
	if app.v2Graphite != nil || app.Carbonserver == nil || len(app.Config.unknownKeys) != 0 {
		t.Fatal("disabled native reads affected the classic listener")
	}
	if _, err := os.Stat(missing); !os.IsNotExist(err) {
		t.Fatalf("disabled native reads touched the root: %v", err)
	}
}

func TestGraphiteReadRequiresExplicitValidSettings(t *testing.T) {
	cfg := NewConfig()
	cfg.Carbonserver.Enabled = true
	cfg.V2 = &v2Config{GraphiteRead: true, GraphitePath: "relative"}
	if err := validateV2Config(cfg); err == nil {
		t.Fatal("relative native root accepted")
	}
	cfg.V2.GraphitePath = t.TempDir()
	if err := validateV2Config(cfg); err != nil {
		t.Fatal(err)
	}
	cfg.Carbonserver.Enabled = false
	if err := validateV2Config(cfg); err == nil {
		t.Fatal("native reads accepted without an HTTP listener")
	}
}
