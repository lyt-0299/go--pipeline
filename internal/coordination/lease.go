package coordination

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrInvalidLease = errors.New("invalid redis lease configuration")
	ErrLeaseHeld    = errors.New("redis lease is held by another worker")
	ErrLeaseLost    = errors.New("redis lease ownership was lost")
)

var releaseScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
end
return 0
`)

var renewScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0
`)

type Manager struct {
	client *redis.Client
	prefix string
	ttl    time.Duration
}

type Lease struct {
	manager *Manager
	key     string
	token   string
}

func NewManager(client *redis.Client, prefix string, ttl time.Duration) *Manager {
	return &Manager{client: client, prefix: prefix, ttl: ttl}
}

func (m *Manager) Acquire(ctx context.Context, name string) (*Lease, error) {
	if m == nil || m.client == nil || m.ttl <= 0 || name == "" {
		return nil, fmt.Errorf("%w: client, non-empty name and positive ttl are required", ErrInvalidLease)
	}
	token, err := randomToken()
	if err != nil {
		return nil, err
	}
	key := m.prefix + name
	// SetNX + TTL 必须是同一条 Redis 命令。若先 SETNX 再 EXPIRE，
	// 进程在两条命令之间崩溃会留下永不过期的死锁。
	ok, err := m.client.SetNX(ctx, key, token, m.ttl).Result()
	if err != nil {
		return nil, fmt.Errorf("acquire redis lease: %w", err)
	}
	if !ok {
		return nil, ErrLeaseHeld
	}
	return &Lease{manager: m, key: key, token: token}, nil
}

func (l *Lease) Renew(ctx context.Context) error {
	result, err := renewScript.Run(ctx, l.manager.client, []string{l.key}, l.token, l.manager.ttl.Milliseconds()).Int64()
	if err != nil {
		return fmt.Errorf("renew redis lease: %w", err)
	}
	if result != 1 {
		return ErrLeaseLost
	}
	return nil
}

func (l *Lease) Release(ctx context.Context) error {
	// 不能直接 DEL：旧 Worker 暂停超过 TTL 后，新 Worker 可能已拿到同名租约。
	// 只有 value 仍是自己的随机 token 时才能删除，避免旧 Worker 误删新锁。
	result, err := releaseScript.Run(ctx, l.manager.client, []string{l.key}, l.token).Int64()
	if err != nil {
		return fmt.Errorf("release redis lease: %w", err)
	}
	if result != 1 {
		return ErrLeaseLost
	}
	return nil
}

// Enter 满足 pipeline.Gate，当前使用一个全局 worker 租约保证
// 多个 Server 实例中只有一个进入 ClaimNextStep + Execute 区间。
func (m *Manager) Enter(ctx context.Context) (func() error, bool, error) {
	lease, err := m.Acquire(ctx, "pipeline-worker")
	if errors.Is(err, ErrLeaseHeld) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return func() error {
		releaseCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		return lease.Release(releaseCtx)
	}, true, nil
}

func randomToken() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", fmt.Errorf("generate lease token: %w", err)
	}
	return hex.EncodeToString(value[:]), nil
}
