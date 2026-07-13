package agentgrpc

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"gitee.com/nanchu7653072/go--pipeline/internal/buildinfo"
)

type AgentConfig struct {
	Addr     string
	AgentID  string
	Token    string
	Capacity int
	Version  string
}

func LoadAgentConfig() (AgentConfig, error) {
	hostname, _ := os.Hostname()
	capacity, err := strconv.Atoi(envDefault("PIPELINE_AGENT_CAPACITY", "1"))
	if err != nil || capacity < 1 || capacity > 128 {
		return AgentConfig{}, fmt.Errorf("PIPELINE_AGENT_CAPACITY must be an integer from 1 to 128")
	}
	cfg := AgentConfig{
		Addr:     envDefault("PIPELINE_AGENT_ADDR", "127.0.0.1:9091"),
		AgentID:  envDefault("PIPELINE_AGENT_ID", hostname),
		Token:    strings.TrimSpace(os.Getenv("PIPELINE_AGENT_SHARED_TOKEN")),
		Capacity: capacity,
		Version:  buildinfo.Version,
	}
	if len(cfg.Token) < 16 {
		return AgentConfig{}, fmt.Errorf("PIPELINE_AGENT_SHARED_TOKEN must contain at least 16 characters")
	}
	if !strings.Contains(cfg.Addr, ":") {
		return AgentConfig{}, fmt.Errorf("PIPELINE_AGENT_ADDR must be host:port")
	}
	return cfg, nil
}

func envDefault(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}
