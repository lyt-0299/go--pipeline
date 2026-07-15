package pipeline

import (
	"context"
	"sync"
	"testing"
	"time"
)

// benchmarkExecutor simulates a slow external adapter. The production fix is
// Worker concurrency, not removing the adapter timeout or spawning unbounded
// goroutines.
type benchmarkExecutor struct{ delay time.Duration }

func (e benchmarkExecutor) Execute(ctx context.Context, _ RunStep) (any, error) {
	timer := time.NewTimer(e.delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return struct{}{}, nil
	}
}

func benchmarkBoundedExecutors(b *testing.B, concurrency int) {
	executor := benchmarkExecutor{delay: 200 * time.Microsecond}
	semaphore := make(chan struct{}, concurrency)
	b.ResetTimer()
	var group sync.WaitGroup
	for index := 0; index < b.N; index++ {
		group.Add(1)
		semaphore <- struct{}{}
		go func() {
			defer group.Done()
			defer func() { <-semaphore }()
			_, _ = executor.Execute(context.Background(), RunStep{})
		}()
	}
	group.Wait()
}

func BenchmarkSlowExecutorSerial(b *testing.B)      { benchmarkBoundedExecutors(b, 1) }
func BenchmarkSlowExecutorFourWorkers(b *testing.B) { benchmarkBoundedExecutors(b, 4) }

func TestBoundedConcurrencyDoesNotExceedConfiguredWorkers(t *testing.T) {
	const limit = 4
	semaphore := make(chan struct{}, limit)
	var group sync.WaitGroup
	var mu sync.Mutex
	running, maximum := 0, 0
	for range 40 {
		group.Add(1)
		semaphore <- struct{}{}
		go func() {
			defer group.Done()
			mu.Lock()
			running++
			if running > maximum {
				maximum = running
			}
			mu.Unlock()
			time.Sleep(time.Millisecond)
			mu.Lock()
			running--
			mu.Unlock()
			<-semaphore
		}()
	}
	group.Wait()
	if maximum != limit {
		t.Fatalf("maximum concurrency=%d want=%d", maximum, limit)
	}
}
