package config

import "testing"

func TestLoadDefaults(t *testing.T) {
	t.Setenv("PIPELINE_ADDR", "")
	t.Setenv("PIPELINE_DB_DSN", "")
	t.Setenv("PIPELINE_LOG_LEVEL", "")
	t.Setenv("PIPELINE_KUBE_MODE", "")
	t.Setenv("PIPELINE_KUBECONFIG", "")
	t.Setenv("PIPELINE_KUBE_ENVIRONMENT", "")
	t.Setenv("PIPELINE_PPROF_ADDR", "")
	t.Setenv("PIPELINE_PPROF_TOKEN", "")
	t.Setenv("PIPELINE_AGENT_SHARED_TOKEN", "")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != ":8090" || cfg.DBDSN != "data/pipeline.db" || cfg.Level != "info" || cfg.KubeMode != "disabled" || cfg.KubeEnvironment != "test" || cfg.PprofEnabled() {
		t.Fatalf("unexpected defaults: %#v", cfg)
	}
}

func TestLoadAgentTokenConfiguration(t *testing.T) {
	tests := []struct {
		name    string
		token   string
		wantErr bool
	}{
		{name: "disabled"},
		{name: "configured", token: "stage19-agent-secret"},
		{name: "short", token: "short", wantErr: true},
		{name: "whitespace", token: "stage19 agent secret", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("PIPELINE_AGENT_SHARED_TOKEN", tt.token)
			cfg, err := Load()
			if (err != nil) != tt.wantErr {
				t.Fatalf("Load() error=%v wantErr=%v", err, tt.wantErr)
			}
			if err == nil && cfg.AgentToken != tt.token {
				t.Fatalf("AgentToken was changed")
			}
		})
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

func TestLoadPprofConfiguration(t *testing.T) {
	tests := []struct {
		name    string
		addr    string
		token   string
		wantErr bool
	}{
		{name: "disabled"},
		{name: "enabled", addr: "127.0.0.1:8091", token: "stage17-diagnostics-token"},
		{name: "address only", addr: "127.0.0.1:8091", wantErr: true},
		{name: "token only", token: "stage17-diagnostics-token", wantErr: true},
		{name: "short token", addr: "127.0.0.1:8091", token: "short", wantErr: true},
		{name: "whitespace token", addr: "127.0.0.1:8091", token: "stage17 token with spaces", wantErr: true},
		{name: "invalid address", addr: "http://localhost:8091", token: "stage17-diagnostics-token", wantErr: true},
		{name: "overlaps public wildcard", addr: "127.0.0.1:8090", token: "stage17-diagnostics-token", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("PIPELINE_ADDR", ":8090")
			t.Setenv("PIPELINE_PPROF_ADDR", tt.addr)
			t.Setenv("PIPELINE_PPROF_TOKEN", tt.token)
			cfg, err := Load()
			if (err != nil) != tt.wantErr {
				t.Fatalf("Load() error=%v wantErr=%v", err, tt.wantErr)
			}
			if err == nil && (tt.addr != "") != cfg.PprofEnabled() {
				t.Fatalf("PprofEnabled()=%v config=%#v", cfg.PprofEnabled(), cfg)
			}
		})
	}
}

func TestLoadRejectsInvalidPublicAddress(t *testing.T) {
	t.Setenv("PIPELINE_ADDR", "http://localhost:8090")
	if _, err := Load(); err == nil {
		t.Fatal("expected invalid public address error")
	}
}
