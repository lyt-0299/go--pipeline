package job

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"gitee.com/nanchu7653072/go--pipeline/internal/node"
)

type Executor interface {
	Execute(context.Context, Job) (any, error)
}

var ErrWorkerClosed = errors.New("job worker is closed")

const (
	defaultPollInterval   = 100 * time.Millisecond
	defaultExecuteTimeout = 5 * time.Second
	defaultFinishTimeout  = 2 * time.Second

	ErrorCodeExecutionFailed   = "EXECUTION_FAILED"
	ErrorCodeExecutionTimeout  = "EXECUTION_TIMEOUT"
	ErrorCodeExecutionCanceled = "EXECUTION_CANCELED"
	ErrorCodeExecutorPanic     = "EXECUTOR_PANIC"
	ErrorCodeResultEncoding    = "RESULT_ENCODING_FAILED"
)

type NodeSnapshotExecutor struct{ nodes NodeReader }

func NewNodeSnapshotExecutor(nodes NodeReader) *NodeSnapshotExecutor {
	return &NodeSnapshotExecutor{nodes: nodes}
}

func (e *NodeSnapshotExecutor) Execute(ctx context.Context, item Job) (any, error) {
	target, err := e.nodes.Get(ctx, item.NodeID)
	if err != nil {
		return nil, fmt.Errorf("load target node: %w", err)
	}
	// stage13 先执行安全、可重复的节点快照任务。第十九阶段再把执行器替换为远程 Agent。
	return map[string]any{
		"node_id": target.ID, "name": target.Name, "address": target.Address,
		"environment": target.Environment, "agent_version": target.AgentVersion,
		"capacity": target.Capacity,
	}, nil
}

type Worker struct {
	repo           Repository
	executor       Executor
	log            *slog.Logger
	pollInterval   time.Duration
	executeTimeout time.Duration
	finishTimeout  time.Duration

	mu      sync.Mutex
	started bool
	closed  bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

func NewWorker(repo Repository, executor Executor, logger *slog.Logger) *Worker {
	if logger == nil {
		logger = slog.Default()
	}
	return &Worker{
		repo: repo, executor: executor, log: logger,
		pollInterval:   defaultPollInterval,
		executeTimeout: defaultExecuteTimeout,
		finishTimeout:  defaultFinishTimeout,
	}
}

func (w *Worker) Start(parent context.Context) error {
	if parent == nil {
		return fmt.Errorf("start job worker: parent context is nil")
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrWorkerClosed
	}
	if w.started {
		return nil
	}
	ctx, cancel := context.WithCancel(parent)
	w.cancel = cancel
	w.started = true
	w.wg.Add(1)
	go w.loop(ctx)
	return nil
}

func (w *Worker) Close() {
	w.mu.Lock()
	w.closed = true
	cancel := w.cancel
	w.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	w.wg.Wait()
}

func (w *Worker) loop(ctx context.Context) {
	defer w.wg.Done()
	ticker := time.NewTicker(w.pollInterval)
	defer ticker.Stop()
	for {
		if err := w.runOne(ctx); err != nil && !errors.Is(err, ErrNoJob) && !errors.Is(err, context.Canceled) {
			w.log.Error("job worker iteration failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (w *Worker) runOne(ctx context.Context) error {
	item, err := w.repo.ClaimNext(ctx, time.Now().UTC())
	if err != nil {
		return err
	}
	executeCtx, cancelExecute := context.WithTimeout(ctx, w.executeTimeout)
	result, executeErr := executeSafely(executeCtx, w.executor, item)
	cancelExecute()
	var panicErr *executorPanicError
	if errors.As(executeErr, &panicErr) {
		w.log.Error("job executor panicked", "job_id", item.ID, "kind", item.Kind,
			"request_id", item.RequestID, "panic", panicErr.value, "stack", string(panicErr.stack))
	} else if executeErr != nil {
		w.log.Error("job execution failed", "job_id", item.ID, "kind", item.Kind,
			"request_id", item.RequestID, "error", executeErr)
	}
	finishedAt := time.Now().UTC()
	// Worker 已认领任务，即使应用开始关闭，也要用短独立 Context 尽力写回终态，
	// 否则任务会永久停在 running。生产还需要租约回收陈旧 running 任务。
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.finishTimeout)
	defer cancel()
	if executeErr != nil {
		code, message := publicExecutionFailure(executeErr)
		return w.repo.Finish(finishCtx, item.ID, StatusFailed, nil, code, message, finishedAt)
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		w.log.Error("encode job result failed", "job_id", item.ID, "kind", item.Kind,
			"request_id", item.RequestID, "error", err)
		return w.repo.Finish(finishCtx, item.ID, StatusFailed, nil,
			ErrorCodeResultEncoding, "job result could not be encoded", finishedAt)
	}
	return w.repo.Finish(finishCtx, item.ID, StatusSucceeded, json.RawMessage(encoded), "", "", finishedAt)
}

type executorPanicError struct {
	value any
	stack []byte
}

func (e *executorPanicError) Error() string { return fmt.Sprintf("executor panic: %v", e.value) }

func executeSafely(ctx context.Context, executor Executor, item Job) (result any, err error) {
	defer func() {
		if value := recover(); value != nil {
			err = &executorPanicError{value: value, stack: debug.Stack()}
		}
	}()
	return executor.Execute(ctx, item)
}

func publicExecutionFailure(err error) (code, message string) {
	var panicErr *executorPanicError
	switch {
	case errors.As(err, &panicErr):
		return ErrorCodeExecutorPanic, "job executor failed unexpectedly"
	case errors.Is(err, context.DeadlineExceeded):
		return ErrorCodeExecutionTimeout, "job execution timed out"
	case errors.Is(err, context.Canceled):
		return ErrorCodeExecutionCanceled, "job execution was canceled"
	default:
		return ErrorCodeExecutionFailed, "job execution failed"
	}
}

var _ NodeReader = (*node.GormRepository)(nil)
