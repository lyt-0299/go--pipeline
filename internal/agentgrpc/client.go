package agentgrpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	agentv1 "gitee.com/nanchu7653072/go-pipeline-agent/gen/agent/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

var (
	ErrInvalidArgument   = errors.New("invalid agent client argument")
	ErrUnauthenticated   = errors.New("agent authentication failed")
	ErrPermissionDenied  = errors.New("agent permission denied")
	ErrResourceExhausted = errors.New("agent resource exhausted")
	ErrUnavailable       = errors.New("agent unavailable")
	ErrInvalidResponse   = errors.New("invalid agent response")
)

type ClientConfig struct {
	Token                 string
	Timeout               time.Duration
	TransportCredentials  credentials.TransportCredentials
	MaxReceiveMessageSize int
}

// Snapshot is the control-plane DTO. Generated protobuf messages remain at
// the transport boundary and do not leak into pipeline persistence models.
type Snapshot struct {
	AgentID      string    `json:"agent_id"`
	Hostname     string    `json:"hostname"`
	AgentVersion string    `json:"agent_version"`
	GOOS         string    `json:"goos"`
	GOARCH       string    `json:"goarch"`
	Capacity     uint32    `json:"capacity"`
	ObservedAt   time.Time `json:"observed_at"`
}

type Client struct {
	token       string
	timeout     time.Duration
	dialOptions []grpc.DialOption

	mu          sync.Mutex
	connections map[string]*grpc.ClientConn
	closed      bool
}

func NewClient(cfg ClientConfig, options ...grpc.DialOption) (*Client, error) {
	if len(cfg.Token) < 16 || strings.IndexFunc(cfg.Token, unicode.IsSpace) >= 0 {
		return nil, fmt.Errorf("%w: token must contain at least 16 bytes and no whitespace", ErrInvalidArgument)
	}
	if cfg.Timeout <= 0 {
		return nil, fmt.Errorf("%w: timeout must be positive", ErrInvalidArgument)
	}
	transportCredentials := cfg.TransportCredentials
	if transportCredentials == nil {
		// stage19 uses plaintext HTTP/2 only for loopback or an explicitly
		// isolated classroom network. Production injects TLS/mTLS here.
		transportCredentials = insecure.NewCredentials()
	}
	maxReceiveMessageSize := cfg.MaxReceiveMessageSize
	if maxReceiveMessageSize == 0 {
		maxReceiveMessageSize = 64 << 10
	}
	if maxReceiveMessageSize < 1024 {
		return nil, fmt.Errorf("%w: max receive message size is too small", ErrInvalidArgument)
	}
	base := []grpc.DialOption{
		grpc.WithTransportCredentials(transportCredentials),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxReceiveMessageSize)),
	}
	return &Client{
		token: cfg.Token, timeout: cfg.Timeout,
		dialOptions: append(base, options...),
		connections: make(map[string]*grpc.ClientConn),
	}, nil
}

func (c *Client) Snapshot(
	ctx context.Context,
	address string,
	runID uint,
	stepID uint,
) (Snapshot, error) {
	// A typed nil *Client stored in an interface is not equal to nil. Fail
	// closed here instead of turning a dependency-injection mistake into a
	// Worker panic.
	if c == nil {
		return Snapshot{}, fmt.Errorf("%w: client is nil", ErrUnavailable)
	}
	if ctx == nil || runID == 0 || stepID == 0 {
		return Snapshot{}, fmt.Errorf("%w: context, run_id and step_id are required", ErrInvalidArgument)
	}
	connection, err := c.connection(address)
	if err != nil {
		return Snapshot{}, err
	}

	requestCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	requestCtx = metadata.AppendToOutgoingContext(
		requestCtx, "authorization", "Bearer "+c.token,
	)
	taskID := fmt.Sprintf("pipeline-run-%d-step-%d", runID, stepID)
	response, err := agentv1.NewAgentExecutorServiceClient(connection).Snapshot(
		requestCtx, &agentv1.SnapshotRequest{TaskId: taskID},
	)
	if err != nil {
		return Snapshot{}, mapRPCError(err)
	}
	return mapSnapshot(response)
}

func (c *Client) connection(address string) (*grpc.ClientConn, error) {
	if c == nil {
		return nil, fmt.Errorf("%w: client is nil", ErrUnavailable)
	}
	address = strings.TrimSpace(address)
	host, portText, err := net.SplitHostPort(address)
	port, portErr := strconv.Atoi(portText)
	if err != nil || strings.TrimSpace(host) == "" || portErr != nil || port < 1 || port > 65535 {
		return nil, fmt.Errorf("%w: invalid agent address", ErrInvalidArgument)
	}

	// ClientConn is safe for concurrent RPCs. This mutex protects only the map
	// and closed state; the network call happens after the lock is released.
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, fmt.Errorf("%w: client is closed", ErrUnavailable)
	}
	if connection := c.connections[address]; connection != nil {
		return connection, nil
	}
	// grpc.NewClient creates the logical ClientConn. The first RPC normally
	// triggers the actual connection attempt.
	connection, err := grpc.NewClient("passthrough:///"+address, c.dialOptions...)
	if err != nil {
		return nil, fmt.Errorf("%w: create ClientConn", ErrUnavailable)
	}
	c.connections[address] = connection
	return connection, nil
}

func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	// Transfer ownership of the complete map while locked, then release network
	// resources outside the critical section.
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	connections := c.connections
	c.connections = nil
	c.mu.Unlock()

	var closeErrors []error
	for address, connection := range connections {
		if err := connection.Close(); err != nil {
			closeErrors = append(closeErrors, fmt.Errorf("close agent connection %s: %w", address, err))
		}
	}
	return errors.Join(closeErrors...)
}

func mapRPCError(err error) error {
	switch status.Code(err) {
	case codes.Canceled:
		return fmt.Errorf("%w: snapshot rpc: %w", ErrUnavailable, context.Canceled)
	case codes.DeadlineExceeded:
		return fmt.Errorf("%w: snapshot rpc: %w", ErrUnavailable, context.DeadlineExceeded)
	case codes.Unauthenticated:
		return fmt.Errorf("%w: snapshot rpc", ErrUnauthenticated)
	case codes.PermissionDenied:
		return fmt.Errorf("%w: snapshot rpc", ErrPermissionDenied)
	case codes.ResourceExhausted:
		return fmt.Errorf("%w: snapshot rpc", ErrResourceExhausted)
	case codes.InvalidArgument:
		return fmt.Errorf("%w: snapshot rpc", ErrInvalidArgument)
	default:
		return fmt.Errorf("%w: snapshot rpc code=%s", ErrUnavailable, status.Code(err))
	}
}

func mapSnapshot(response *agentv1.SnapshotResponse) (Snapshot, error) {
	if response == nil || strings.TrimSpace(response.GetAgentId()) == "" ||
		response.GetCapacity() == 0 {
		return Snapshot{}, ErrInvalidResponse
	}
	observed := response.GetObservedAt()
	if observed == nil || observed.CheckValid() != nil {
		return Snapshot{}, ErrInvalidResponse
	}
	return Snapshot{
		AgentID: response.GetAgentId(), Hostname: response.GetHostname(),
		AgentVersion: response.GetAgentVersion(), GOOS: response.GetGoOs(),
		GOARCH: response.GetGoArch(), Capacity: response.GetCapacity(),
		ObservedAt: observed.AsTime().UTC(),
	}, nil
}
