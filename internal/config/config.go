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
