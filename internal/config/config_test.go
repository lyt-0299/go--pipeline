package config

import "testing"

func TestLoadDefaults(t *testing.T) {
	t.Setenv("PIPELINE_ADDR", "")
	t.Setenv("PIPELINE_DB_DSN", "")
	t.Setenv("PIPELINE_LOG_LEVEL", "")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != ":8090" || cfg.DBDSN != "data/pipeline.db" || cfg.Level != "info" {
		t.Fatalf("unexpected defaults: %#v", cfg)
	}
}

func TestLoadRejectsUnknownLogLevel(t *testing.T) {
	t.Setenv("PIPELINE_LOG_LEVEL", "verbose")
	if _, err := Load(); err == nil {
		t.Fatal("expected invalid log level error")
	}
}
