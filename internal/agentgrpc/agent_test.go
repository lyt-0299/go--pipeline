package agentgrpc

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
)

func TestSnapshotUsesMetadataAuthenticationAndStableDTO(t *testing.T) {
	listener := bufconn.Listen(1024 * 1024)
	server, err := NewServer(ServerConfig{AgentID: "agent-test-01", Version: "1.0.0", Token: "classroom-secret", Capacity: 2})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); _ = listener.Close() })

	var dialCount atomic.Int32
	dialer := grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
		dialCount.Add(1)
		return listener.Dial()
	})
	client := NewClient("classroom-secret", dialer)
	t.Cleanup(func() { _ = client.Close() })
	snapshot, err := client.Snapshot(context.Background(), "bufnet", 15, 2)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.AgentID != "agent-test-01" || snapshot.AgentVersion != "1.0.0" || snapshot.Capacity != 2 || snapshot.GOOS == "" {
		t.Fatalf("snapshot=%#v", snapshot)
	}
	if _, err := client.Snapshot(context.Background(), "bufnet", 16, 1); err != nil {
		t.Fatal(err)
	}
	if got := dialCount.Load(); got != 1 {
		t.Fatalf("two RPCs should reuse one ClientConn, dial count=%d", got)
	}

	wrongToken := NewClient("wrong-classroom-secret", dialer)
	t.Cleanup(func() { _ = wrongToken.Close() })
	if _, err := wrongToken.Snapshot(context.Background(), "bufnet", 15, 2); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("expected unauthenticated, got %v", err)
	}
}

func TestClosedClientRejectsNewRPC(t *testing.T) {
	client := NewClient("classroom-secret")
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Snapshot(context.Background(), "127.0.0.1:9091", 1, 1); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("expected closed client to be unavailable, got %v", err)
	}
}

func TestNewServerRejectsMissingCredential(t *testing.T) {
	if _, err := NewServer(ServerConfig{AgentID: "agent-1", Capacity: 1}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("error=%v", err)
	}
}
