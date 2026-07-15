package config

import (
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"unicode"

	"k8s.io/apimachinery/pkg/util/validation"
)

type Config struct {
	Addr              string
	DBDSN             string
	Level             string
	KubeMode          string
	Kubeconfig        string
	KubeEnvironment   string
	PprofAddr         string
	PprofToken        string
	WorkerConcurrency int
	AgentToken        string
	AgentCAFile       string
	AgentCertFile     string
	AgentKeyFile      string
	AgentServerName   string
}

func Load() (Config, error) {
	// 课程项目给出可运行默认值，同时允许容器或 systemd 用环境变量覆盖。
	// 配置统一在这里读取，业务包因此不需要到处调用 os.Getenv。
	cfg := Config{
		Addr:            envOrDefault("PIPELINE_ADDR", ":8090"),
		DBDSN:           envOrDefault("PIPELINE_DB_DSN", "data/pipeline.db"),
		Level:           strings.ToLower(envOrDefault("PIPELINE_LOG_LEVEL", "info")),
		KubeMode:        strings.ToLower(envOrDefault("PIPELINE_KUBE_MODE", "disabled")),
		Kubeconfig:      strings.TrimSpace(os.Getenv("PIPELINE_KUBECONFIG")),
		KubeEnvironment: strings.ToLower(envOrDefault("PIPELINE_KUBE_ENVIRONMENT", "test")),
		PprofAddr:       strings.TrimSpace(os.Getenv("PIPELINE_PPROF_ADDR")),
		// Secret 不做 TrimSpace；带空白的值应被拒绝，而不是被悄悄改成另一个 Token。
		PprofToken:        os.Getenv("PIPELINE_PPROF_TOKEN"),
		WorkerConcurrency: 4,
		AgentToken:        os.Getenv("PIPELINE_AGENT_SHARED_TOKEN"),
		AgentCAFile:       strings.TrimSpace(os.Getenv("PIPELINE_AGENT_CA_FILE")),
		AgentCertFile:     strings.TrimSpace(os.Getenv("PIPELINE_AGENT_CERT_FILE")),
		AgentKeyFile:      strings.TrimSpace(os.Getenv("PIPELINE_AGENT_KEY_FILE")),
		AgentServerName:   strings.TrimSpace(os.Getenv("PIPELINE_AGENT_SERVER_NAME")),
	}
	workerConcurrency, err := strconv.Atoi(envOrDefault("PIPELINE_WORKER_CONCURRENCY", "4"))
	if err != nil || workerConcurrency < 1 || workerConcurrency > 64 {
		return Config{}, fmt.Errorf("PIPELINE_WORKER_CONCURRENCY must be an integer from 1 to 64")
	}
	cfg.WorkerConcurrency = workerConcurrency
	publicAddr, err := net.ResolveTCPAddr("tcp", cfg.Addr)
	if err != nil {
		return Config{}, fmt.Errorf("PIPELINE_ADDR must be a valid host:port or :port: %w", err)
	}
	pprofAddrSet := cfg.PprofAddr != ""
	pprofTokenSet := cfg.PprofToken != ""
	if pprofAddrSet != pprofTokenSet {
		return Config{}, fmt.Errorf("PIPELINE_PPROF_ADDR and PIPELINE_PPROF_TOKEN must be configured together")
	}
	if pprofAddrSet {
		if len(cfg.PprofToken) < 16 {
			return Config{}, fmt.Errorf("PIPELINE_PPROF_TOKEN must contain at least 16 bytes")
		}
		if strings.IndexFunc(cfg.PprofToken, unicode.IsSpace) >= 0 {
			return Config{}, fmt.Errorf("PIPELINE_PPROF_TOKEN must not contain whitespace")
		}
		pprofAddr, err := net.ResolveTCPAddr("tcp", cfg.PprofAddr)
		if err != nil {
			return Config{}, fmt.Errorf("PIPELINE_PPROF_ADDR must be a valid host:port or :port: %w", err)
		}
		if tcpAddressesOverlap(publicAddr, pprofAddr) {
			return Config{}, fmt.Errorf("PIPELINE_PPROF_ADDR must not overlap PIPELINE_ADDR")
		}
	}
	// Agent is optional so migrate/doctor and local-only execution do not need
	// an unrelated network secret. Once configured, malformed credentials fail
	// before opening the database or starting workers.
	if cfg.AgentToken != "" {
		if len(cfg.AgentToken) < 16 {
			return Config{}, fmt.Errorf("PIPELINE_AGENT_SHARED_TOKEN must contain at least 16 bytes")
		}
		if strings.IndexFunc(cfg.AgentToken, unicode.IsSpace) >= 0 {
			return Config{}, fmt.Errorf("PIPELINE_AGENT_SHARED_TOKEN must not contain whitespace")
		}
	}
	configuredTLSValues := 0
	for _, value := range []string{cfg.AgentCAFile, cfg.AgentCertFile, cfg.AgentKeyFile, cfg.AgentServerName} {
		if value != "" {
			configuredTLSValues++
		}
	}
	if configuredTLSValues != 0 && configuredTLSValues != 4 {
		return Config{}, fmt.Errorf("PIPELINE_AGENT_CA_FILE, CERT_FILE, KEY_FILE and SERVER_NAME must be configured together")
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
	if problems := validation.IsDNS1123Label(cfg.KubeEnvironment); len(problems) > 0 {
		return Config{}, fmt.Errorf("PIPELINE_KUBE_ENVIRONMENT must be a DNS label")
	}
	return cfg, nil
}

func (c Config) PprofEnabled() bool {
	return c.PprofAddr != "" && c.PprofToken != ""
}

func tcpAddressesOverlap(left, right *net.TCPAddr) bool {
	if left == nil || right == nil || left.Port != right.Port {
		return false
	}
	leftWildcard := len(left.IP) == 0 || left.IP.IsUnspecified()
	rightWildcard := len(right.IP) == 0 || right.IP.IsUnspecified()
	return leftWildcard || rightWildcard || left.IP.Equal(right.IP)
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
