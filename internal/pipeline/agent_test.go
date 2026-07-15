package pipeline

import (
	"context"
	"errors"
	"io"
	"log/slog"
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

func TestAgentUnavailableClosesRunIntoAuditableTerminalState(t *testing.T) {
	repo := newTestRepository(t)
	definition := Definition{Name: "agent failure", Environment: "test", Version: 1, Enabled: true, CreatedBy: 7,
		Steps: []Step{{Position: 1, Name: "snapshot", Kind: StepKindAgentSnapshot, NodeID: 1}}}
	if err := repo.CreateDefinition(context.Background(), &definition); err != nil {
		t.Fatal(err)
	}
	run, err := repo.CreateRun(context.Background(), definition, 7, "request-agent-down")
	if err != nil {
		t.Fatal(err)
	}
	executor := NewExecutor(
		testNodes{1: {ID: 1, Address: "127.0.0.1:19091"}}, nil,
		WithAgentClient(&fakeAgentClient{err: agentgrpc.ErrUnavailable}),
	)
	worker := NewWorker(repo, executor, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := worker.runOne(context.Background()); err != nil {
		t.Fatal(err)
	}
	finished, err := repo.GetRun(context.Background(), run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if finished.Status != StatusFailed || finished.Steps[0].Status != StatusFailed || finished.ErrorCode == "" {
		t.Fatalf("agent failure must not remain running: %#v", finished)
	}
}

var _ AgentClient = (*fakeAgentClient)(nil)
