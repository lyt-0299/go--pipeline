package config

import "testing"

func TestLoadDefaults(t *testing.T) {
	t.Setenv("PIPELINE_ADDR", "")
	t.Setenv("PIPELINE_DB_DSN", "")
	t.Setenv("PIPELINE_LOG_LEVEL", "")
	t.Setenv("PIPELINE_KUBE_MODE", "")
	t.Setenv("PIPELINE_KUBECONFIG", "")
	t.Setenv("PIPELINE_KUBE_ENVIRONMENT", "")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != ":8090" || cfg.DBDSN != "data/pipeline.db" || cfg.Level != "info" || cfg.KubeMode != "disabled" || cfg.KubeEnvironment != "test" {
		t.Fatalf("unexpected defaults: %#v", cfg)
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

func TestLoadRejectsInvalidKubernetesEnvironment(t *testing.T) {
	t.Setenv("PIPELINE_KUBE_ENVIRONMENT", "Prod_East")
	if _, err := Load(); err == nil {
		t.Fatal("expected invalid kubernetes environment error")
	}
}
