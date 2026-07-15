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

	"gitee.com/nanchu7653072/go--pipeline/internal/agentgrpc"
	"gitee.com/nanchu7653072/go--pipeline/internal/kube"
)

type Executor interface {
	Execute(context.Context, RunStep) (any, error)
}

type DeploymentOperator interface {
	UpdateDeploymentImage(context.Context, kube.UpdateDeploymentImageInput) (kube.DeploymentImageResult, error)
	WaitDeploymentRollout(context.Context, kube.WaitRolloutInput) (kube.DeploymentSummary, error)
}

// AgentClient is defined by the consuming pipeline package. The concrete
// gRPC adapter satisfies it without coupling the worker to *agentgrpc.Client.
type AgentClient interface {
	Snapshot(context.Context, string, uint, uint) (agentgrpc.Snapshot, error)
}

// Observer 是 Worker 向观测层暴露的窄接口。pipeline 包不依赖 Prometheus，
// telemetry.Metrics 只需实现这两个方法即可由应用装配。
type Observer interface {
	StepFinished(kind, result string, duration time.Duration)
	RunFinished(result string)
}

type Gate interface {
	// entered=false, err=nil 表示另一个实例持有租约，当前轮询安静跳过。
	// callback 必须使用传入的 Context；失租时 Gate 会取消它。
	Within(context.Context, func(context.Context) error) (entered bool, err error)
}

// QueueObserver is optional so business execution does not depend on one
// metrics implementation. queueWait measures persisted queued -> claimed.
type QueueObserver interface {
	QueueObserved(kind string, queueWait time.Duration, queued, running int64)
}

type QueueInspector interface {
	CountRunStates(context.Context) (queued, running int64, err error)
}

type noopObserver struct{}

func (noopObserver) StepFinished(string, string, time.Duration) {}
func (noopObserver) RunFinished(string)                         {}

type noopGate struct{}

func (noopGate) Within(ctx context.Context, work func(context.Context) error) (bool, error) {
	return true, work(ctx)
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
	ErrWorkerClosed             = errors.New("pipeline worker is closed")
	ErrUnsupportedStep          = errors.New("unsupported pipeline step")
	ErrAgentClientNotConfigured = errors.New("agent client is not configured")
)

// StepExecutor 把 Worker 的通用生命周期与具体执行适配器分开。
type StepExecutor struct {
	nodes NodeReader
	kube  DeploymentOperator
	agent AgentClient
}

type ExecutorOption func(*StepExecutor)

func WithAgentClient(client AgentClient) ExecutorOption {
	return func(executor *StepExecutor) {
		executor.agent = client
	}
}

func NewExecutor(
	nodes NodeReader,
	deploymentOperator DeploymentOperator,
	options ...ExecutorOption,
) *StepExecutor {
	executor := &StepExecutor{nodes: nodes, kube: deploymentOperator}
	for _, option := range options {
		if option != nil {
			option(executor)
		}
	}
	return executor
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
	case StepKindAgentSnapshot:
		return e.snapshotAgent(ctx, step)
	default:
		return nil, fmt.Errorf("%w: %s", ErrUnsupportedStep, step.Kind)
	}
}

func (e *StepExecutor) snapshotAgent(ctx context.Context, step RunStep) (any, error) {
	if e.agent == nil {
		return nil, ErrAgentClientNotConfigured
	}
	if e.nodes == nil {
		return nil, fmt.Errorf("node reader is not configured")
	}
	target, err := e.nodes.Get(ctx, step.NodeID)
	if err != nil {
		return nil, fmt.Errorf("load agent node: %w", err)
	}
	// For agent.snapshot only, Node.Address is the Agent gRPC host:port.
	// Stable Run/RunStep IDs become the cross-process task_id in the adapter.
	return e.agent.Snapshot(ctx, target.Address, step.RunID, step.ID)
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

type WorkerOption func(*Worker)

// WithObserver 用函数选项保持 NewWorker 的基础依赖稳定；未注入时使用空实现，
// 业务测试无需理解 Prometheus，也无需在每个调用点传 nil。
func WithObserver(observer Observer) WorkerOption {
	return func(worker *Worker) {
		if observer != nil {
			worker.observer = observer
		}
	}
}

// WithGate keeps Redis out of the pipeline package. The coordination adapter
// satisfies this option, while tests and single-instance runs use noopGate.
func WithGate(gate Gate) WorkerOption {
	return func(worker *Worker) {
		if gate != nil {
			worker.gate = gate
		}
	}
}

func WithConcurrency(concurrency int) WorkerOption {
	return func(worker *Worker) {
		if concurrency > 0 {
			worker.concurrency = concurrency
		}
	}
}

type Worker struct {
	repo           Repository
	executor       Executor
	log            *slog.Logger
	observer       Observer
	gate           Gate
	pollInterval   time.Duration
	executeTimeout time.Duration
	finishTimeout  time.Duration
	concurrency    int

	mu      sync.Mutex
	started bool
	closed  bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

func NewWorker(repo Repository, executor Executor, logger *slog.Logger, options ...WorkerOption) *Worker {
	if logger == nil {
		logger = slog.Default()
	}
	worker := &Worker{
		repo: repo, executor: executor, log: logger, observer: noopObserver{}, gate: noopGate{},
		pollInterval: defaultPollInterval, executeTimeout: defaultExecuteTimeout,
		finishTimeout: defaultFinishTimeout,
		concurrency:   1,
	}
	for _, option := range options {
		if option != nil {
			option(worker)
		}
	}
	return worker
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
	w.wg.Add(w.concurrency)
	for range w.concurrency {
		go w.loop(ctx)
	}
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
	entered, err := w.gate.Within(ctx, w.runWithinGate)
	if err != nil {
		return fmt.Errorf("enter pipeline worker gate: %w", err)
	}
	if !entered {
		return ErrNoStep
	}
	return nil
}

func (w *Worker) runWithinGate(ctx context.Context) error {
	run, step, err := w.repo.ClaimNextStep(ctx, time.Now().UTC())
	if err != nil {
		return err
	}
	w.observeQueue(ctx, step.Kind, time.Since(run.CreatedAt))

	executeCtx, cancelExecute := context.WithTimeout(ctx, w.executeTimeout)
	startedAt := time.Now()
	value, executeErr := executeSafely(executeCtx, w.executor, step)
	executionDuration := time.Since(startedAt)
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
		if err := w.repo.FinishStep(finishCtx, run.ID, step.ID, StepOutcome{
			Status: StatusFailed, ErrorCode: code, Error: message,
		}, finishedAt); err != nil {
			return err
		}
		// 先持久化业务终态，再发出旁路指标；数据库失败时不能谎报完成。
		w.observeStepFinished(step.Kind, StatusFailed, executionDuration)
		w.observeRunFinished(StatusFailed)
		return nil
	}

	encoded, err := json.Marshal(value)
	if err != nil {
		w.log.Error("encode pipeline step result failed",
			"run_id", run.ID, "step_id", step.ID, "kind", step.Kind,
			"request_id", run.RequestID, "error", err,
		)
		if finishErr := w.repo.FinishStep(finishCtx, run.ID, step.ID, StepOutcome{
			Status: StatusFailed, ErrorCode: ErrorCodeResultEncoding,
			Error: "pipeline step result could not be encoded",
		}, finishedAt); finishErr != nil {
			return finishErr
		}
		w.observeStepFinished(step.Kind, StatusFailed, executionDuration)
		w.observeRunFinished(StatusFailed)
		return nil
	}

	if err := w.repo.FinishStep(finishCtx, run.ID, step.ID, StepOutcome{
		Status: StatusSucceeded, Result: string(encoded),
	}, finishedAt); err != nil {
		return err
	}
	w.observeStepFinished(step.Kind, StatusSucceeded, executionDuration)

	// FinishStep 只有在最后一步完成时才会把 Run 改成 succeeded。
	// 重读持久化状态，避免每个成功 Step 都重复增加 Run 终态计数。
	finishedRun, err := w.repo.GetRun(finishCtx, run.ID)
	if err != nil {
		w.log.Warn("read pipeline run for metrics failed", "run_id", run.ID, "error", err)
		return nil
	}
	if finishedRun.Status == StatusSucceeded {
		w.observeRunFinished(StatusSucceeded)
	}
	return nil
}

func (w *Worker) observeQueue(ctx context.Context, kind string, queueWait time.Duration) {
	observer, ok := w.observer.(QueueObserver)
	if !ok {
		return
	}
	var queued, running int64
	if inspector, ok := w.repo.(QueueInspector); ok {
		var err error
		queued, running, err = inspector.CountRunStates(ctx)
		if err != nil {
			w.log.Warn("inspect pipeline queue state failed", "error", err)
			return
		}
	}
	observer.QueueObserved(kind, queueWait, queued, running)
}

func (w *Worker) observeStepFinished(kind, result string, duration time.Duration) {
	defer func() {
		if value := recover(); value != nil {
			w.log.Error("pipeline observer panicked", "operation", "step_finished", "panic", value)
		}
	}()
	w.observer.StepFinished(kind, result, duration)
}

func (w *Worker) observeRunFinished(result string) {
	defer func() {
		if value := recover(); value != nil {
			w.log.Error("pipeline observer panicked", "operation", "run_finished", "panic", value)
		}
	}()
	w.observer.RunFinished(result)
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
