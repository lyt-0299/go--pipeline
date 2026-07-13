package agentgrpc

import "testing"

func TestLoadAgentConfigRequiresToken(t *testing.T) {
	t.Setenv("PIPELINE_AGENT_SHARED_TOKEN", "")
	if _, err := LoadAgentConfig(); err == nil {
		t.Fatal("expected missing token error")
	}
}

func TestLoadAgentConfigParsesCapacity(t *testing.T) {
	t.Setenv("PIPELINE_AGENT_SHARED_TOKEN", "stage19-agent-secret")
	t.Setenv("PIPELINE_AGENT_CAPACITY", "4")
	cfg, err := LoadAgentConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Capacity != 4 || cfg.AgentID == "" {
		t.Fatalf("config=%#v", cfg)
	}
}
