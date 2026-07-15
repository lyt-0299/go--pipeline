package agentgrpc

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	agentv1 "gitee.com/nanchu7653072/go-pipeline-agent/gen/agent/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const clientTestToken = "stage19-agent-secret"

type testAgentServer struct {
	agentv1.UnimplementedAgentExecutorServiceServer
	token string
}

func (s *testAgentServer) Snapshot(
	ctx context.Context,
	request *agentv1.SnapshotRequest,
) (*agentv1.SnapshotResponse, error) {
	values := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(values) != 1 || values[0] != "Bearer "+s.token {
		return nil, status.Error(codes.Unauthenticated, "invalid credential")
	}
	switch request.GetTaskId() {
	case "pipeline-run-98-step-1":
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	case "pipeline-run-97-step-1":
		return &agentv1.SnapshotResponse{AgentId: "agent-test", Capacity: 1}, nil
	case "pipeline-run-96-step-1":
		return &agentv1.SnapshotResponse{AgentId: "agent-test", Hostname: strings.Repeat("x", 128<<10), Capacity: 1, ObservedAt: timestamppb.Now()}, nil
	default:
		return &agentv1.SnapshotResponse{
			AgentId: "agent-test", Hostname: "host-test", AgentVersion: "stage19",
			GoOs: "linux", GoArch: "arm64", Capacity: 4,
			ObservedAt: timestamppb.New(time.Unix(1_700_000_000, 0).UTC()),
		}, nil
	}
}

type clientHarness struct {
	listener  *bufconn.Listener
	dialCount atomic.Int32
}

func newClientHarness(t *testing.T) *clientHarness {
	t.Helper()
	h := &clientHarness{listener: bufconn.Listen(1 << 20)}
	server := grpc.NewServer()
	agentv1.RegisterAgentExecutorServiceServer(server, &testAgentServer{token: clientTestToken})
	go func() { _ = server.Serve(h.listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = h.listener.Close()
	})
	return h
}

func (h *clientHarness) option() grpc.DialOption {
	return grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
		h.dialCount.Add(1)
		return h.listener.Dial()
	})
}

func newTestClient(t *testing.T, h *clientHarness, token string, timeout time.Duration) *Client {
	t.Helper()
	client, err := NewClient(ClientConfig{Token: token, Timeout: timeout}, h.option())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestSnapshotMapsResponseAndReusesConnection(t *testing.T) {
	h := newClientHarness(t)
	client := newTestClient(t, h, clientTestToken, time.Second)
	for index := 1; index <= 2; index++ {
		snapshot, err := client.Snapshot(context.Background(), "bufnet:9091", uint(index), 1)
		if err != nil {
			t.Fatal(err)
		}
		if snapshot.AgentID != "agent-test" || snapshot.Capacity != 4 ||
			snapshot.ObservedAt.Unix() != 1_700_000_000 {
			t.Fatalf("snapshot=%#v", snapshot)
		}
	}
	if got := h.dialCount.Load(); got != 1 {
		t.Fatalf("two RPCs should reuse one connection, dial count=%d", got)
	}
}

func TestSnapshotPreservesAuthenticationDeadlineAndCancellation(t *testing.T) {
	h := newClientHarness(t)
	wrongToken := newTestClient(t, h, "wrong-stage19-token", time.Second)
	if _, err := wrongToken.Snapshot(context.Background(), "bufnet:9091", 1, 1); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("authentication error=%v", err)
	}

	deadlineClient := newTestClient(t, h, clientTestToken, 20*time.Millisecond)
	_, err := deadlineClient.Snapshot(context.Background(), "bufnet:9091", 98, 1)
	if !errors.Is(err, ErrUnavailable) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline error=%v", err)
	}

	cancelClient := newTestClient(t, h, clientTestToken, time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = cancelClient.Snapshot(ctx, "bufnet:9091", 1, 1)
	if !errors.Is(err, ErrUnavailable) || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation error=%v", err)
	}
}

func TestSnapshotRejectsInvalidResponseAndArguments(t *testing.T) {
	h := newClientHarness(t)
	client := newTestClient(t, h, clientTestToken, time.Second)
	if _, err := client.Snapshot(context.Background(), "bufnet:9091", 97, 1); !errors.Is(err, ErrInvalidResponse) {
		t.Fatalf("response error=%v", err)
	}
	if _, err := client.Snapshot(context.Background(), "not-an-address", 1, 1); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("address error=%v", err)
	}
	if _, err := client.Snapshot(nil, "bufnet:9091", 1, 1); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("nil context error=%v", err)
	}
	if _, err := client.Snapshot(context.Background(), "bufnet:9091", 96, 1); !errors.Is(err, ErrResourceExhausted) {
		t.Fatalf("oversized response error=%v", err)
	}
}

func TestClientConcurrentRPCsAndClose(t *testing.T) {
	h := newClientHarness(t)
	client := newTestClient(t, h, clientTestToken, time.Second)
	var wg sync.WaitGroup
	errorsByCall := make(chan error, 20)
	for index := 1; index <= 20; index++ {
		wg.Add(1)
		go func(runID uint) {
			defer wg.Done()
			_, err := client.Snapshot(context.Background(), "bufnet:9091", runID, 1)
			errorsByCall <- err
		}(uint(index))
	}
	wg.Wait()
	close(errorsByCall)
	for err := range errorsByCall {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := h.dialCount.Load(); got != 1 {
		t.Fatalf("concurrent RPCs should reuse one connection, dial count=%d", got)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("second Close must be idempotent: %v", err)
	}
	if _, err := client.Snapshot(context.Background(), "bufnet:9091", 1, 1); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("closed client error=%v", err)
	}
}

func TestNewClientValidatesSecretAndTimeout(t *testing.T) {
	for _, cfg := range []ClientConfig{
		{Token: "short", Timeout: time.Second},
		{Token: "stage19 token with spaces", Timeout: time.Second},
		{Token: clientTestToken, Timeout: 0},
	} {
		if _, err := NewClient(cfg); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("config=%#v error=%v", cfg, err)
		}
	}
}

func TestNilClientFailsClosed(t *testing.T) {
	var client *Client
	var dependency interface {
		Snapshot(context.Context, string, uint, uint) (Snapshot, error)
	} = client
	if dependency == nil {
		t.Fatal("typed nil should demonstrate a non-nil interface value")
	}
	if _, err := dependency.Snapshot(
		context.Background(), "127.0.0.1:9091", 1, 1,
	); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("nil client error=%v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("nil client Close() error=%v", err)
	}
}
