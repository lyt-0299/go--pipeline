package config

import (
	"slices"
	"testing"
	"time"
)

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
	t.Setenv("PIPELINE_REDIS_ADDR", "")
	t.Setenv("PIPELINE_REDIS_USERNAME", "")
	t.Setenv("PIPELINE_REDIS_PASSWORD", "")
	t.Setenv("PIPELINE_REDIS_DB", "")
	t.Setenv("PIPELINE_REDIS_LEASE_TTL", "")
	t.Setenv("PIPELINE_KAFKA_BROKERS", "")
	t.Setenv("PIPELINE_KAFKA_TOPIC", "")

	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != ":8090" || cfg.DBDSN != "data/pipeline.db" || cfg.Level != "info" || cfg.KubeMode != "disabled" || cfg.KubeEnvironment != "test" || cfg.PprofEnabled() || cfg.RedisLeaseTTL != 30*time.Second || cfg.KafkaTopic != "pipeline.events" {
		t.Fatalf("unexpected defaults: %#v", cfg)
	}
}

func TestLoadRedisAndKafkaConfiguration(t *testing.T) {
	t.Setenv("PIPELINE_REDIS_ADDR", "redis.internal:6379")
	t.Setenv("PIPELINE_REDIS_USERNAME", "pipeline")
	t.Setenv("PIPELINE_REDIS_PASSWORD", " secret with spaces ")
	t.Setenv("PIPELINE_REDIS_DB", "2")
	t.Setenv("PIPELINE_REDIS_LEASE_TTL", "45s")
	t.Setenv("PIPELINE_KAFKA_BROKERS", "kafka-a:9092, kafka-b:9092")
	t.Setenv("PIPELINE_KAFKA_TOPIC", "pipeline.events.test")
	cfg, err := Load()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RedisPassword != " secret with spaces " || cfg.RedisDB != 2 || cfg.RedisLeaseTTL != 45*time.Second {
		t.Fatalf("redis config=%#v", cfg)
	}
	if !slices.Equal(cfg.KafkaBrokers, []string{"kafka-a:9092", "kafka-b:9092"}) || cfg.KafkaTopic != "pipeline.events.test" {
		t.Fatalf("kafka config=%#v", cfg)
	}
}

func TestLoadRejectsInvalidCoordinationAndBrokerConfiguration(t *testing.T) {
	tests := []struct {
		name, redisAddr, redisTTL, brokers string
	}{
		{name: "redis missing port", redisAddr: "redis.internal", redisTTL: "30s"},
		{name: "lease too short", redisAddr: "redis.internal:6379", redisTTL: "1s"},
		{name: "broker missing host", brokers: ":9092"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("PIPELINE_REDIS_ADDR", tt.redisAddr)
			t.Setenv("PIPELINE_REDIS_LEASE_TTL", tt.redisTTL)
			t.Setenv("PIPELINE_KAFKA_BROKERS", tt.brokers)
			if _, err := Load(); err == nil {
				t.Fatal("expected configuration error")
			}
		})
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
