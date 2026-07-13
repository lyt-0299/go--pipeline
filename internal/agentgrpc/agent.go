package agentgrpc

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	agentv1 "gitee.com/nanchu7653072/go--pipeline/gen/agent/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

var (
	ErrInvalidArgument = errors.New("invalid agent rpc argument")
	ErrUnauthenticated = errors.New("agent authentication failed")
	ErrUnavailable     = errors.New("agent unavailable")
)

type ServerConfig struct {
	AgentID  string
	Version  string
	Token    string
	Capacity int
}

type Snapshot struct {
	AgentID      string `json:"agent_id"`
	Hostname     string `json:"hostname"`
	AgentVersion string `json:"agent_version"`
	GOOS         string `json:"goos"`
	GOARCH       string `json:"goarch"`
	Capacity     int32  `json:"capacity"`
	ObservedUnix int64  `json:"observed_unix"`
}

type service struct {
	agentv1.UnimplementedAgentExecutorServiceServer
	cfg      ServerConfig
	hostname string
}

func NewServer(cfg ServerConfig) (*grpc.Server, error) {
	cfg.AgentID = strings.TrimSpace(cfg.AgentID)
	cfg.Token = strings.TrimSpace(cfg.Token)
	if cfg.AgentID == "" || len(cfg.Token) < 16 || cfg.Capacity < 1 {
		return nil, fmt.Errorf("%w: agent_id, token of at least 16 bytes and positive capacity are required", ErrInvalidArgument)
	}
	hostname, err := os.Hostname()
	if err != nil {
		return nil, fmt.Errorf("read hostname: %w", err)
	}
	implementation := &service{cfg: cfg, hostname: hostname}
	server := grpc.NewServer(grpc.UnaryInterceptor(authInterceptor(cfg.Token)))
	agentv1.RegisterAgentExecutorServiceServer(server, implementation)
	// 标准 gRPC health service 供调度器检查 RPC server，不代替业务 Snapshot 调用。
	healthServer := health.NewServer()
	healthServer.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(server, healthServer)
	return server, nil
}

func authInterceptor(expected string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		values := metadata.ValueFromIncomingContext(ctx, "authorization")
		provided := ""
		if len(values) == 1 && strings.HasPrefix(values[0], "Bearer ") {
			provided = strings.TrimPrefix(values[0], "Bearer ")
		}
		// Token 是秘密值，比较使用常量时间函数；日志中也不应输出 provided。
		if subtle.ConstantTimeCompare([]byte(provided), []byte(expected)) != 1 {
			return nil, status.Error(codes.Unauthenticated, "invalid agent credential")
		}
		return handler(ctx, req)
	}
}

func (s *service) Snapshot(_ context.Context, request *agentv1.SnapshotRequest) (*agentv1.SnapshotResponse, error) {
	if request == nil || strings.TrimSpace(request.GetTaskId()) == "" || len(request.GetTaskId()) > 128 || len(request.GetRequestId()) > 128 {
		return nil, status.Error(codes.InvalidArgument, "task_id is required and identifiers must not exceed 128 bytes")
	}
	return &agentv1.SnapshotResponse{
		AgentId: s.cfg.AgentID, Hostname: s.hostname, AgentVersion: s.cfg.Version,
		Goos: runtime.GOOS, Goarch: runtime.GOARCH, Capacity: int32(s.cfg.Capacity),
		ObservedUnix: time.Now().UTC().Unix(),
	}, nil
}

type Client struct {
	token       string
	timeout     time.Duration
	opts        []grpc.DialOption
	mu          sync.Mutex
	connections map[string]*grpc.ClientConn
	closed      bool
}

func NewClient(token string, opts ...grpc.DialOption) *Client {
	base := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	return &Client{
		token: strings.TrimSpace(token), timeout: 3 * time.Second,
		opts: append(base, opts...), connections: make(map[string]*grpc.ClientConn),
	}
}

func (c *Client) Snapshot(ctx context.Context, address string, runID, stepID uint) (Snapshot, error) {
	address = strings.TrimSpace(address)
	if address == "" || len(c.token) < 16 || runID == 0 || stepID == 0 {
		return Snapshot{}, fmt.Errorf("%w: address, token of at least 16 bytes, run_id and step_id are required", ErrInvalidArgument)
	}
	connection, err := c.connection(address)
	if err != nil {
		return Snapshot{}, err
	}
	requestCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	requestCtx = metadata.AppendToOutgoingContext(requestCtx, "authorization", "Bearer "+c.token)
	response, err := agentv1.NewAgentExecutorServiceClient(connection).Snapshot(requestCtx, &agentv1.SnapshotRequest{
		TaskId:    "pipeline-run-" + strconv.FormatUint(uint64(runID), 10) + "-step-" + strconv.FormatUint(uint64(stepID), 10),
		RequestId: "run-" + strconv.FormatUint(uint64(runID), 10),
	})
	if err != nil {
		switch status.Code(err) {
		case codes.Unauthenticated:
			return Snapshot{}, fmt.Errorf("%w: snapshot rpc", ErrUnauthenticated)
		case codes.InvalidArgument:
			return Snapshot{}, fmt.Errorf("%w: snapshot rpc", ErrInvalidArgument)
		default:
			return Snapshot{}, fmt.Errorf("%w: snapshot rpc: %v", ErrUnavailable, err)
		}
	}
	return Snapshot{
		AgentID: response.GetAgentId(), Hostname: response.GetHostname(), AgentVersion: response.GetAgentVersion(),
		GOOS: response.GetGoos(), GOARCH: response.GetGoarch(), Capacity: response.GetCapacity(), ObservedUnix: response.GetObservedUnix(),
	}, nil
}

func (c *Client) connection(address string) (*grpc.ClientConn, error) {
	// ClientConn 支持并发 RPC；这里用 Mutex 只保护 map 和关闭状态，不包住真正 RPC。
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, fmt.Errorf("%w: agent client is closed", ErrUnavailable)
	}
	if connection := c.connections[address]; connection != nil {
		return connection, nil
	}
	// grpc.NewClient 只建立长期 ClientConn 对象；实际拨号会在第一次 RPC 时发生。
	connection, err := grpc.NewClient("passthrough:///"+address, c.opts...)
	if err != nil {
		return nil, fmt.Errorf("%w: create client: %v", ErrUnavailable, err)
	}
	c.connections[address] = connection
	return connection, nil
}

func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	var closeErrors []error
	for address, connection := range c.connections {
		if err := connection.Close(); err != nil {
			closeErrors = append(closeErrors, fmt.Errorf("close agent connection %s: %w", address, err))
		}
	}
	clear(c.connections)
	// errors.Join 保留每个地址的关闭错误，调用方仍可用 errors.Is/As 检查错误链。
	return errors.Join(closeErrors...)
}
