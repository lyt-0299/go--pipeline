package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"

	"gitee.com/nanchu7653072/go--pipeline/internal/kube"
)

type Executor interface {
	Execute(context.Context, RunStep) (any, error)
}

type DeploymentOperator interface {
	UpdateDeploymentImage(context.Context, kube.UpdateDeploymentImageInput) (kube.DeploymentImageResult, error)
	WaitDeploymentRollout(context.Context, kube.WaitRolloutInput) (kube.DeploymentSummary, error)
}

const (
	defaultPollInterval   = 100 * time.Millisecond
	defaultExecuteTimeout = 2 * time.Minute
	defaultFinishTimeout  = 2 * time.Second

	ErrorCodeExecutionFailed   = "EXECUTION_FAILED"
	ErrorCodeExecutionTimeout  = "EXECUTION_TIMEOUT"
	ErrorCodeExecutionCanceled = "EXECUTION_CANCELED"
	ErrorCodeExecutorPanic     = "EXECUTOR_PANIC"
	ErrorCodeResultEncoding    = "RESULT_ENCODING_FAILED"
)

var (
	ErrWorkerClosed    = errors.New("pipeline worker is closed")
	ErrUnsupportedStep = errors.New("unsupported pipeline step")
)

// StepExecutor 把 Worker 的通用生命周期与具体执行适配器分开。
type StepExecutor struct {
	nodes NodeReader
	kube  DeploymentOperator
}

func NewExecutor(nodes NodeReader, deploymentOperator DeploymentOperator) *StepExecutor {
	return &StepExecutor{nodes: nodes, kube: deploymentOperator}
}

// NewSnapshotExecutor 保留给只验证串行编排的测试和最小示例。
func NewSnapshotExecutor(nodes NodeReader) *StepExecutor {
	return NewExecutor(nodes, nil)
}

func (e *StepExecutor) Execute(ctx context.Context, step RunStep) (any, error) {
	switch step.Kind {
	case StepKindNodeSnapshot:
		return e.snapshotNode(ctx, step)
	case StepKindDeploymentImage:
		return e.updateDeployment(ctx, step)
	default:
		return nil, fmt.Errorf("%w: %s", ErrUnsupportedStep, step.Kind)
	}
}

func (e *StepExecutor) snapshotNode(ctx context.Context, step RunStep) (any, error) {
	if e.nodes == nil {
		return nil, fmt.Errorf("node reader is not configured")
	}
	target, err := e.nodes.Get(ctx, step.NodeID)
	if err != nil {
		return nil, fmt.Errorf("load step node: %w", err)
	}
	return map[string]any{
		"node_id": target.ID, "name": target.Name, "address": target.Address,
		"environment": target.Environment, "agent_version": target.AgentVersion,
		"capacity": target.Capacity,
	}, nil
}

func (e *StepExecutor) updateDeployment(ctx context.Context, step RunStep) (any, error) {
	if e.kube == nil {
		return nil, fmt.Errorf("kubernetes deployment operator is not configured")
	}
	var parameters DeploymentStepParameters
	if err := json.Unmarshal([]byte(step.Parameters), &parameters); err != nil {
		return nil, fmt.Errorf("decode deployment step parameters: %w", err)
	}
	updated, err := e.kube.UpdateDeploymentImage(ctx, kube.UpdateDeploymentImageInput{
		Namespace: parameters.Namespace, Name: parameters.Deployment,
		Container: parameters.Container, Image: parameters.Image,
	})
	if err != nil {
		return nil, fmt.Errorf("update deployment image: %w", err)
	}
	rolledOut, err := e.kube.WaitDeploymentRollout(ctx, kube.WaitRolloutInput{
		Namespace: parameters.Namespace, Name: parameters.Deployment,
		Generation: updated.Generation,
	})
	if err != nil {
		return nil, fmt.Errorf("wait deployment rollout: %w", err)
	}
	return map[string]any{"update": updated, "rollout": rolledOut}, nil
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
		pollInterval: defaultPollInterval, executeTimeout: defaultExecuteTimeout,
		finishTimeout: defaultFinishTimeout,
	}
}

func (w *Worker) Start(parent context.Context) error {
	if parent == nil {
		return fmt.Errorf("start pipeline worker: parent context is nil")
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
		if err := w.runOne(ctx); err != nil && !errors.Is(err, ErrNoStep) && !errors.Is(err, context.Canceled) {
			w.log.Error("pipeline worker iteration failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (w *Worker) runOne(ctx context.Context) error {
	run, step, err := w.repo.ClaimNextStep(ctx, time.Now().UTC())
	if err != nil {
		return err
	}
	executeCtx, cancelExecute := context.WithTimeout(ctx, w.executeTimeout)
	value, executeErr := executeSafely(executeCtx, w.executor, step)
	cancelExecute()

	var panicErr *executorPanicError
	if errors.As(executeErr, &panicErr) {
		w.log.Error("pipeline executor panicked",
			"run_id", run.ID, "step_id", step.ID, "kind", step.Kind,
			"request_id", run.RequestID, "panic", panicErr.value, "stack", string(panicErr.stack),
		)
	} else if executeErr != nil {
		w.log.Error("pipeline step execution failed",
			"run_id", run.ID, "step_id", step.ID, "kind", step.Kind,
			"request_id", run.RequestID, "error", executeErr,
		)
	}

	finishedAt := time.Now().UTC()
	// 即使 Worker Context 已取消，也用短独立预算尽力把已认领步骤收口。
	finishCtx, cancelFinish := context.WithTimeout(context.WithoutCancel(ctx), w.finishTimeout)
	defer cancelFinish()
	if executeErr != nil {
		code, message := publicExecutionFailure(executeErr)
		return w.repo.FinishStep(finishCtx, run.ID, step.ID, StepOutcome{
			Status: StatusFailed, ErrorCode: code, Error: message,
		}, finishedAt)
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		w.log.Error("encode pipeline step result failed",
			"run_id", run.ID, "step_id", step.ID, "kind", step.Kind,
			"request_id", run.RequestID, "error", err,
		)
		return w.repo.FinishStep(finishCtx, run.ID, step.ID, StepOutcome{
			Status: StatusFailed, ErrorCode: ErrorCodeResultEncoding,
			Error: "pipeline step result could not be encoded",
		}, finishedAt)
	}
	return w.repo.FinishStep(finishCtx, run.ID, step.ID, StepOutcome{
		Status: StatusSucceeded, Result: string(encoded),
	}, finishedAt)
}

type executorPanicError struct {
	value any
	stack []byte
}

func (e *executorPanicError) Error() string { return fmt.Sprintf("executor panic: %v", e.value) }

func executeSafely(ctx context.Context, executor Executor, step RunStep) (result any, err error) {
	defer func() {
		if value := recover(); value != nil {
			err = &executorPanicError{value: value, stack: debug.Stack()}
		}
	}()
	return executor.Execute(ctx, step)
}

func publicExecutionFailure(err error) (code string, message string) {
	var panicErr *executorPanicError
	switch {
	case errors.As(err, &panicErr):
		return ErrorCodeExecutorPanic, "pipeline executor failed unexpectedly"
	case errors.Is(err, context.DeadlineExceeded):
		return ErrorCodeExecutionTimeout, "pipeline step execution timed out"
	case errors.Is(err, context.Canceled):
		return ErrorCodeExecutionCanceled, "pipeline step execution was canceled"
	default:
		return ErrorCodeExecutionFailed, "pipeline step execution failed"
	}
}
