package pipeline

import (
	"context"
	"errors"
	"testing"
	"time"

	"gitee.com/nanchu7653072/go--pipeline/internal/agentgrpc"
)

type fakeAgentClient struct {
	address string
	runID   uint
	stepID  uint
	result  agentgrpc.Snapshot
	err     error
}

func (f *fakeAgentClient) Snapshot(
	_ context.Context,
	address string,
	runID uint,
	stepID uint,
) (agentgrpc.Snapshot, error) {
	f.address, f.runID, f.stepID = address, runID, stepID
	return f.result, f.err
}

func TestAgentSnapshotUsesNodeAddressAndStableRunIDs(t *testing.T) {
	remote := &fakeAgentClient{result: agentgrpc.Snapshot{
		AgentID: "agent-test-01", Capacity: 4, ObservedAt: time.Unix(1_700_000_000, 0),
	}}
	executor := NewExecutor(
		testNodes{9: {ID: 9, Name: "remote", Address: "127.0.0.1:19091", Environment: "test"}},
		nil,
		WithAgentClient(remote),
	)
	value, err := executor.Execute(context.Background(), RunStep{
		ID: 12, RunID: 7, Kind: StepKindAgentSnapshot, NodeID: 9,
	})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, ok := value.(agentgrpc.Snapshot)
	if !ok || snapshot.AgentID != "agent-test-01" {
		t.Fatalf("value=%#v", value)
	}
	if remote.address != "127.0.0.1:19091" || remote.runID != 7 || remote.stepID != 12 {
		t.Fatalf("remote call address=%q run=%d step=%d", remote.address, remote.runID, remote.stepID)
	}
}

func TestAgentSnapshotFailsClosedWithoutClient(t *testing.T) {
	executor := NewExecutor(testNodes{1: {ID: 1, Address: "127.0.0.1:9091"}}, nil)
	_, err := executor.Execute(context.Background(), RunStep{
		ID: 1, RunID: 1, Kind: StepKindAgentSnapshot, NodeID: 1,
	})
	if !errors.Is(err, ErrAgentClientNotConfigured) {
		t.Fatalf("error=%v", err)
	}
}

func TestCreateDefinitionAcceptsAgentSnapshotForScopedNode(t *testing.T) {
	repo := newTestRepository(t)
	service := NewService(
		repo,
		testNodes{1: {ID: 1, Name: "agent", Environment: "test"}},
		testAuthorizer{allowed: true, scope: []string{"test"}},
	)
	definition, err := service.CreateDefinition(context.Background(), 7, CreateDefinitionInput{
		Name: "remote snapshot", Environment: "test",
		Steps: []StepInput{{Name: "inspect agent", Kind: StepKindAgentSnapshot, NodeID: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(definition.Steps) != 1 || definition.Steps[0].Kind != StepKindAgentSnapshot {
		t.Fatalf("definition=%#v", definition)
	}
}

var _ AgentClient = (*fakeAgentClient)(nil)
