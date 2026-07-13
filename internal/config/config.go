package config

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
)

type Config struct {
	Addr  string
	DBDSN string
	Level string
}

func Load() (Config, error) {
	// 课程项目给出可运行默认值，同时允许容器或 systemd 用环境变量覆盖。
	// 配置统一在这里读取，业务包因此不需要到处调用 os.Getenv。
	cfg := Config{
		Addr:  envOrDefault("PIPELINE_ADDR", ":8090"),
		DBDSN: envOrDefault("PIPELINE_DB_DSN", "data/pipeline.db"),
		Level: strings.ToLower(envOrDefault("PIPELINE_LOG_LEVEL", "info")),
	}
	if !strings.HasPrefix(cfg.Addr, ":") && !strings.Contains(cfg.Addr, ":") {
		return Config{}, fmt.Errorf("PIPELINE_ADDR must be host:port or :port")
	}
	switch cfg.Level {
	case "debug", "info", "warn", "error":
	default:
		return Config{}, fmt.Errorf("unsupported PIPELINE_LOG_LEVEL %q", cfg.Level)
	}
	return cfg, nil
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
