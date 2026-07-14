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
	t.Cleanup(func() { _ = client.Close() })
	manager, err := NewManager(client, "test:", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	first, err := manager.Acquire(context.Background(), "worker")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Acquire(context.Background(), "worker"); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("second acquire error=%v", err)
	}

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

func TestWithinCancelsWorkWhenRenewalLosesOwnership(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	manager, err := newManager(client, "test:", 90*time.Millisecond, 10*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		entered, err := manager.Within(context.Background(), func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return context.Cause(ctx)
		})
		if !entered && err == nil {
			err = errors.New("work never entered the lease")
		}
		done <- err
	}()
	<-started
	server.Set("test:pipeline-worker", "new-owner")

	select {
	case err := <-done:
		if !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("within error=%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("renewal loss did not cancel work")
	}
	if got, err := server.Get("test:pipeline-worker"); err != nil || got != "new-owner" {
		t.Fatalf("new owner value=%q error=%v", got, err)
	}
}

func TestWithinReleasesAfterSuccessfulWork(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	manager, err := NewManager(client, "test:", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	entered, err := manager.Within(context.Background(), func(ctx context.Context) error {
		if ctx.Err() != nil {
			t.Fatalf("work context is already canceled: %v", ctx.Err())
		}
		return nil
	})
	if err != nil || !entered {
		t.Fatalf("entered=%v error=%v", entered, err)
	}
	if server.Exists("test:pipeline-worker") {
		t.Fatal("successful work left the lease key behind")
	}
}

func TestNewManagerRejectsLeaseWithoutPositiveTTL(t *testing.T) {
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	if _, err := NewManager(client, "test:", 0); !errors.Is(err, ErrInvalidLease) {
		t.Fatalf("error=%v", err)
	}
	if keys := server.Keys(); len(keys) != 0 {
		t.Fatalf("invalid lease created keys: %v", keys)
	}
}
