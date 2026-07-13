package coordination

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestLeaseCannotDeleteNewOwnersValue(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager := NewManager(client, "test:", 5*time.Second)
	first, err := manager.Acquire(context.Background(), "worker")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Acquire(context.Background(), "worker"); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("second acquire error=%v", err)
	}

	// 模拟 first 停顿到 TTL 过期，second 获得了新 token。
	server.FastForward(6 * time.Second)
	second, err := manager.Acquire(context.Background(), "worker")
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Release(context.Background()); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("stale release error=%v", err)
	}
	if err := second.Renew(context.Background()); err != nil {
		t.Fatalf("new owner was deleted: %v", err)
	}
	if err := second.Release(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestAcquireRejectsLeaseWithoutPositiveTTL(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	manager := NewManager(client, "test:", 0)
	if _, err := manager.Acquire(context.Background(), "worker"); !errors.Is(err, ErrInvalidLease) {
		t.Fatalf("error=%v", err)
	}
	if keys := server.Keys(); len(keys) != 0 {
		t.Fatalf("invalid lease must not create a permanent key: %v", keys)
	}
}
