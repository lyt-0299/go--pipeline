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

// Manager implements pipeline.Gate without importing the pipeline package.
// The consuming package owns the interface; this concrete adapter owns Redis
// command semantics and the renewal goroutine.
type Manager struct {
	client     *redis.Client
	prefix     string
	ttl        time.Duration
	renewEvery time.Duration
}

type Lease struct {
	manager *Manager
	key     string
	token   string
}

func NewManager(client *redis.Client, prefix string, ttl time.Duration) (*Manager, error) {
	return newManager(client, prefix, ttl, ttl/3)
}

func newManager(client *redis.Client, prefix string, ttl, renewEvery time.Duration) (*Manager, error) {
	if client == nil || prefix == "" || ttl < time.Millisecond || renewEvery < time.Millisecond || renewEvery >= ttl {
		return nil, fmt.Errorf("%w: client, prefix and ttl > renew interval >= 1ms are required", ErrInvalidLease)
	}
	return &Manager{client: client, prefix: prefix, ttl: ttl, renewEvery: renewEvery}, nil
}

func (m *Manager) Acquire(ctx context.Context, name string) (*Lease, error) {
	if m == nil || m.client == nil || ctx == nil || name == "" || m.ttl < time.Millisecond {
		return nil, fmt.Errorf("%w: manager, context, name and positive millisecond ttl are required", ErrInvalidLease)
	}
	token, err := randomToken()
	if err != nil {
		return nil, err
	}
	key := m.prefix + name
	// go-redis encodes NX and the TTL in one SET command. Splitting SETNX and
	// EXPIRE would leave a permanent key if the process died between them.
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
	if l == nil || l.manager == nil || l.manager.client == nil || ctx == nil {
		return ErrInvalidLease
	}
	result, err := renewScript.Run(
		ctx, l.manager.client, []string{l.key}, l.token, l.manager.ttl.Milliseconds(),
	).Int64()
	if err != nil {
		return fmt.Errorf("renew redis lease: %w", err)
	}
	if result != 1 {
		return ErrLeaseLost
	}
	return nil
}

func (l *Lease) Release(ctx context.Context) error {
	if l == nil || l.manager == nil || l.manager.client == nil || ctx == nil {
		return ErrInvalidLease
	}
	// A delayed owner must not delete a value installed by a newer owner.
	result, err := releaseScript.Run(ctx, l.manager.client, []string{l.key}, l.token).Int64()
	if err != nil {
		return fmt.Errorf("release redis lease: %w", err)
	}
	if result != 1 {
		return ErrLeaseLost
	}
	return nil
}

// Within acquires the global Pipeline permit, renews it while work runs, and
// cancels work as soon as Redis can no longer prove ownership. entered=false
// with a nil error is normal competition; Redis failures remain errors.
func (m *Manager) Within(parent context.Context, work func(context.Context) error) (bool, error) {
	if parent == nil || work == nil {
		return false, fmt.Errorf("%w: parent context and work are required", ErrInvalidLease)
	}
	lease, err := m.Acquire(parent, "pipeline-worker")
	if errors.Is(err, ErrLeaseHeld) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	leaseCtx, cancelLease := context.WithCancelCause(parent)
	renewed := make(chan error, 1)
	go func() {
		renewed <- lease.renewUntilCanceled(leaseCtx, cancelLease)
	}()

	workErr := work(leaseCtx)
	// Stop the ticker owner and wait before releasing, so PEXPIRE cannot race
	// with the final compare-and-delete after this function returns.
	cancelLease(context.Canceled)
	renewErr := <-renewed

	releaseCtx, cancelRelease := context.WithTimeout(context.WithoutCancel(parent), time.Second)
	releaseErr := lease.Release(releaseCtx)
	cancelRelease()
	if renewErr != nil && errors.Is(releaseErr, ErrLeaseLost) {
		// The renewal error already describes the ownership loss; a second copy
		// from compare-and-delete adds no new branch information.
		releaseErr = nil
	}
	return true, errors.Join(workErr, renewErr, releaseErr)
}

func (l *Lease) renewUntilCanceled(ctx context.Context, cancel context.CancelCauseFunc) error {
	ticker := time.NewTicker(l.manager.renewEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := l.Renew(ctx); err != nil {
				// A concurrent normal shutdown may cancel the Redis command. It is
				// already represented by the parent Context, not a lease failure.
				if ctx.Err() != nil {
					return nil
				}
				cancel(err)
				return err
			}
		}
	}
}

func randomToken() (string, error) {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		return "", fmt.Errorf("generate lease token: %w", err)
	}
	return hex.EncodeToString(value[:]), nil
}
