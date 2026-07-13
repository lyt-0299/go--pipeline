package pipeline

import (
	"context"
	"net"
	"testing"

	"gitee.com/nanchu7653072/go--pipeline/internal/agentgrpc"
	"gitee.com/nanchu7653072/go--pipeline/internal/node"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
)

func TestAgentSnapshotStepCallsAuthenticatedGRPCExecutor(t *testing.T) {
	listener := bufconn.Listen(1024 * 1024)
	server, err := agentgrpc.NewServer(agentgrpc.ServerConfig{
		AgentID: "remote-01", Version: "stage19", Token: "stage19-shared-secret", Capacity: 3,
	})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })

	client := agentgrpc.NewClient("stage19-shared-secret", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
		return listener.Dial()
	}))
	executor := NewSnapshotExecutor(testNodes{
		9: node.Node{ID: 9, Name: "remote", Address: "bufnet", Environment: "test"},
	}, client)
	result, err := executor.Execute(context.Background(), RunStep{
		ID: 12, RunID: 7, Kind: StepKindAgentSnapshot, NodeID: 9,
	})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, ok := result.(agentgrpc.Snapshot)
	if !ok || snapshot.AgentID != "remote-01" || snapshot.Capacity != 3 {
		t.Fatalf("result=%#v", result)
	}
}
