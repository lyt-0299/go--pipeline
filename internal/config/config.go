package config

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
)

type Config struct {
	Addr          string
	DBDSN         string
	Level         string
	KubeMode      string
	Kubeconfig    string
	PprofAddr     string
	AgentToken    string
	RedisAddr     string
	RedisPassword string
	KafkaBrokers  []string
	KafkaTopic    string
}

func Load() (Config, error) {
	// 课程项目给出可运行默认值，同时允许容器或 systemd 用环境变量覆盖。
	// 配置统一在这里读取，业务包因此不需要到处调用 os.Getenv。
	cfg := Config{
		Addr:       envOrDefault("PIPELINE_ADDR", ":8090"),
		DBDSN:      envOrDefault("PIPELINE_DB_DSN", "data/pipeline.db"),
		Level:      strings.ToLower(envOrDefault("PIPELINE_LOG_LEVEL", "info")),
		KubeMode:   strings.ToLower(envOrDefault("PIPELINE_KUBE_MODE", "disabled")),
		Kubeconfig: strings.TrimSpace(os.Getenv("PIPELINE_KUBECONFIG")),
		// 默认空表示不启动 pprof。调试端口可暴露 goroutine、内存和运行时细节，
		// 不应在用户未知情时跟随业务端口一起开放。
		PprofAddr: strings.TrimSpace(os.Getenv("PIPELINE_PPROF_ADDR")),
		// 空 Token 只表示本进程不能执行 agent.snapshot，不影响本地 node.snapshot。
		AgentToken:    strings.TrimSpace(os.Getenv("PIPELINE_AGENT_SHARED_TOKEN")),
		RedisAddr:     strings.TrimSpace(os.Getenv("PIPELINE_REDIS_ADDR")),
		RedisPassword: os.Getenv("PIPELINE_REDIS_PASSWORD"),
		KafkaBrokers:  splitNonEmpty(os.Getenv("PIPELINE_KAFKA_BROKERS")),
		KafkaTopic:    envOrDefault("PIPELINE_KAFKA_TOPIC", "pipeline.events"),
	}
	if !strings.HasPrefix(cfg.Addr, ":") && !strings.Contains(cfg.Addr, ":") {
		return Config{}, fmt.Errorf("PIPELINE_ADDR must be host:port or :port")
	}
	switch cfg.Level {
	case "debug", "info", "warn", "error":
	default:
		return Config{}, fmt.Errorf("unsupported PIPELINE_LOG_LEVEL %q", cfg.Level)
	}
	switch cfg.KubeMode {
	case "disabled", "kubeconfig", "incluster":
	default:
		return Config{}, fmt.Errorf("unsupported PIPELINE_KUBE_MODE %q", cfg.KubeMode)
	}
	if cfg.KubeMode == "kubeconfig" && cfg.Kubeconfig == "" {
		return Config{}, fmt.Errorf("PIPELINE_KUBECONFIG is required in kubeconfig mode")
	}
	if cfg.PprofAddr != "" && !strings.HasPrefix(cfg.PprofAddr, ":") && !strings.Contains(cfg.PprofAddr, ":") {
		return Config{}, fmt.Errorf("PIPELINE_PPROF_ADDR must be host:port, :port, or empty")
	}
	if cfg.PprofAddr != "" && cfg.PprofAddr == cfg.Addr {
		return Config{}, fmt.Errorf("PIPELINE_PPROF_ADDR must differ from PIPELINE_ADDR")
	}
	return cfg, nil
}

func splitNonEmpty(raw string) []string {
	var result []string
	for _, item := range strings.Split(raw, ",") {
		if item = strings.TrimSpace(item); item != "" {
			result = append(result, item)
		}
	}
	return result
}

func (c Config) LogLevel() slog.Level {
	// 对外返回 slog.Level，调用方不必知道字符串到日志等级的映射细节。
	switch c.Level {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

func envOrDefault(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}
