package config

import "testing"

func TestLoadDefaults(t *testing.T) {
	t.Setenv("PIPELINE_ADDR", "")
	t.Setenv("PIPELINE_DB_DSN", "")
	t.Setenv("PIPELINE_LOG_LEVEL", "")
	t.Setenv("PIPELINE_KUBE_MODE", "")
	t.Setenv("PIPELINE_KUBECONFIG", "")
	t.Setenv("PIPELINE_PPROF_ADDR", "")
	t.Setenv("PIPELINE_AGENT_SHARED_TOKEN", "")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != ":8090" || cfg.DBDSN != "data/pipeline.db" || cfg.Level != "info" || cfg.KubeMode != "disabled" {
		t.Fatalf("unexpected defaults: %#v", cfg)
	}
}

func TestLoadRejectsPprofOnPublicServerAddress(t *testing.T) {
	t.Setenv("PIPELINE_ADDR", ":8090")
	t.Setenv("PIPELINE_PPROF_ADDR", ":8090")
	if _, err := Load(); err == nil {
		t.Fatal("expected pprof and public address conflict")
	}
}

func TestLoadRequiresKubeconfigPath(t *testing.T) {
	t.Setenv("PIPELINE_KUBE_MODE", "kubeconfig")
	t.Setenv("PIPELINE_KUBECONFIG", "")
	if _, err := Load(); err == nil {
		t.Fatal("expected missing kubeconfig error")
	}
}

func TestLoadRejectsUnknownLogLevel(t *testing.T) {
	t.Setenv("PIPELINE_LOG_LEVEL", "verbose")
	if _, err := Load(); err == nil {
		t.Fatal("expected invalid log level error")
	}
}

func TestLoadRejectsShortAgentToken(t *testing.T) {
	t.Setenv("PIPELINE_AGENT_SHARED_TOKEN", "short")
	if _, err := Load(); err == nil {
		t.Fatal("expected short agent token error")
	}
}
